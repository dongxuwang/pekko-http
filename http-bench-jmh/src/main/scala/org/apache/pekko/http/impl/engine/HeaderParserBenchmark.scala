/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file is part of the Apache Pekko project, which was derived from Akka.
 */

/*
 * Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
 */

package org.apache.pekko.http.impl.engine

import java.util.concurrent.TimeUnit

import scala.concurrent.Await
import scala.concurrent.duration._

import org.openjdk.jmh.annotations._

import org.apache.pekko
import pekko.actor.ActorSystem
import pekko.http.impl.engine.parsing.HttpHeaderParser
import pekko.http.impl.settings.ParserSettingsImpl
import pekko.http.scaladsl.model.{ HttpHeader, MediaType }
import pekko.http.scaladsl.settings.ParserSettings
import pekko.util.ByteString

import com.typesafe.config.ConfigFactory

@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@BenchmarkMode(Array(Mode.Throughput))
private[engine] class HeaderParserBenchmark {
  @Param(Array("no", "yes"))
  var withCustomMediaTypes = "no"

  private implicit val system: ActorSystem = ActorSystem("header-parser-benchmark")

  private val request = """GET / HTTP/1.1
      |
      |Content-Type: application/json
      |Accept: application/json, text/plain
      |Content-Length: 0
    """.stripMargin

  private val firstHeaderStart = request.indexOf('\n') + 2
  private val requestBytes = ByteString(request)

  private val requestIdHeader = "x-request-id"
  private val requestIdValues = Vector.tabulate(256)(i => f"benchmark-request-$i%04d")

  private val unknownHeader = "x-benchmark-unknown"
  private val unknownHeaderValue = "benchmark"
  private val unknownHeaderBytes = headerBytes(unknownHeader, unknownHeaderValue)

  private var cachedHeadersParser: HttpHeaderParser = null
  private var cacheMissParser: HttpHeaderParser = null
  private var fullTrieParser: HttpHeaderParser = null
  private var contiguousInputs: Array[ByteString] = null
  private var fragmentedInputs: Array[ByteString] = null
  private var inputIndex = 0

  @Setup
  def setup(): Unit = {
    val parserSettings = settings()

    cachedHeadersParser = primedParser(parserSettings)

    cacheMissParser = prepareCacheMissParser(parserSettings)
    contiguousInputs = requestIdValues.map(headerBytes(requestIdHeader, _)).toArray
    fragmentedInputs = contiguousInputs.map(splitRequestIdHeader)
    verifyCacheMissInputs()

    fullTrieParser = prepareFullTrie(parserSettings)
    inputIndex = 0
  }

  @TearDown
  def tearDown(): Unit = {
    Await.result(system.terminate(), 5.seconds)
  }

  @Benchmark
  def bench_parse_headers(): Int = {
    val next = cachedHeadersParser.parseHeaderLine(requestBytes, firstHeaderStart)()
    cachedHeadersParser.parseHeaderLine(requestBytes, next)()
  }

  @Benchmark
  def bench_parse_value_cache_miss(): Int =
    parseRequestId(contiguousInputs)

  @Benchmark
  def bench_parse_fragmented_value_cache_miss(): Int =
    parseRequestId(fragmentedInputs)

  @Benchmark
  def bench_parse_unknown_header_with_full_trie(): Int =
    fullTrieParser.parseHeaderLine(unknownHeaderBytes)()

  private def prepareCacheMissParser(parserSettings: ParserSettings): HttpHeaderParser = {
    // Fill the only cache slot with a value outside the measured input pool.
    val cacheLimits = parserSettings.headerValueCacheLimits.updated(requestIdHeader, 1)
    val parser = primedParser(parserSettings.withHeaderValueCacheLimits(cacheLimits))
    val seedValue = "seed"
    val seed = headerBytes(requestIdHeader, seedValue)
    val cachedHeader = checkedHeader(parser, seed, requestIdHeader, seedValue)
    require(checkedHeader(parser, seed, requestIdHeader, seedValue) eq cachedHeader, "Seed header should be cached")
    parser
  }

  private def splitRequestIdHeader(input: ByteString): ByteString = {
    val nameSplit = "x-req".length
    val valueSplit = s"$requestIdHeader: benchmark-".length
    // Compact each slice so concatenation cannot merge adjacent views of the same array.
    input.take(nameSplit).compact ++ input.slice(nameSplit, valueSplit).compact ++ input.drop(valueSplit).compact
  }

  private def verifyCacheMissInputs(): Unit = {
    val trieSizesBefore = cacheMissParser.formatSizes
    for (i <- requestIdValues.indices) {
      val value = requestIdValues(i)
      val fragmented = fragmentedInputs(i)
      require(fragmented.asByteBuffers.size == 3, "Expected three input fragments")
      val first = checkedHeader(cacheMissParser, contiguousInputs(i), requestIdHeader, value)
      val second = checkedHeader(cacheMissParser, fragmented, requestIdHeader, value)
      require(first ne second, s"Request ID $value should miss the cache on both parses")
    }
    require(cacheMissParser.formatSizes == trieSizesBefore, "Measured header values should not grow the trie")
  }

  private def prepareFullTrie(parserSettings: ParserSettings): HttpHeaderParser = {
    val full = primedParser(parserSettings)
    val valueCapacity = 255
    for (i <- 0 until valueCapacity)
      full.parseHeaderLine(headerBytes(s"x-benchmark-filler-$i", "seed"))()
    val fullTrieSizes = full.formatSizes
    require(fullTrieSizes.endsWith(s", $valueCapacity values"), s"Expected a full header trie, got $fullTrieSizes")
    checkedHeader(full, unknownHeaderBytes, unknownHeader, unknownHeaderValue)
    require(full.formatSizes == fullTrieSizes, "Unknown header should not grow the full trie")
    full
  }

  private def headerBytes(name: String, value: String): ByteString =
    ByteString(s"$name: $value\r\n\r\n")

  private def primedParser(parserSettings: ParserSettings): HttpHeaderParser =
    HttpHeaderParser.prime(HttpHeaderParser.unprimed(parserSettings, system.log, _ => ()))

  private def checkedHeader(parser: HttpHeaderParser, input: ByteString, name: String, value: String): HttpHeader = {
    val next = parser.parseHeaderLine(input)()
    val header = parser.resultHeader
    // The final CRLF is the empty line after this header.
    val expectedNext = input.length - 2
    require(next == expectedNext, s"Expected offset $expectedNext after parsing $name, got $next")
    require(header.is(name) && header.value == value, s"Unexpected header $header")
    header
  }

  private def settings(): ParserSettings = {
    val root = ConfigFactory.load()
    val settings = ParserSettingsImpl.fromSubConfig(root, root.getConfig("pekko.http.server.parsing"))
    if (withCustomMediaTypes == "no") settings
    else settings.withCustomMediaTypes(
      MediaType.customWithOpenCharset("application", "json"))
  }

  private def parseRequestId(inputs: Array[ByteString]): Int = {
    val input = inputs(inputIndex)
    inputIndex += 1
    if (inputIndex == inputs.length) inputIndex = 0
    cacheMissParser.parseHeaderLine(input)()
  }
}
