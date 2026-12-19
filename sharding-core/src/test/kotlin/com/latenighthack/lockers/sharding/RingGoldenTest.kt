package com.latenighthack.lockers.sharding

import assertk.assertThat
import assertk.assertions.isEqualTo
import java.io.File
import kotlin.test.Test

/**
 * Emits (and, once committed, verifies) the cross-language golden vectors for the ring in
 * `src/test/resources/golden/ring-v1.json`. The Go port (`go/internal/ring`) asserts byte-identical
 * hashes, shards, owners and movements against this file, so any change to hashing, byte encoding,
 * vnode derivation or tie-breaking is a wire-visible change and must be a new golden version.
 *
 * Regenerate deliberately with `LOCKERS_UPDATE_GOLDEN=1 ./gradlew :sharding-core:test --tests '*RingGoldenTest*'`.
 */
class RingGoldenTest {
    private val goldenFile = File("src/test/resources/golden/ring-v1.json")

    private val room = Keyspace(0)
    private val keyspaces = listOf(Keyspace(0), Keyspace(1), Keyspace(30), Keyspace.SESSION)

    // ---- deterministic fixtures -------------------------------------------------------------

    /** 100 ASCII ids + 100 pseudo-random 16-byte binary ids (SplitMix64 stream, fixed seed). */
    private val keys: List<ByteArray> = run {
        val out = ArrayList<ByteArray>()
        for (i in 0 until 100) out.add("room-$i".encodeToByteArray())
        var state = 0x1234_5678_9ABC_DEF0L
        repeat(100) {
            val bytes = ByteArray(16)
            for (half in 0 until 2) {
                state += -0x61c8864680b583ebL // 0x9E3779B97F4A7C15
                val v = mix64(state)
                for (i in 0 until 8) bytes[half * 8 + i] = (v ushr (8 * (7 - i))).toByte()
            }
            out.add(bytes)
        }
        out
    }

    private fun nodes(vararg names: String) = names.map { NodeId(it) }
    private fun numbered(prefix: String, n: Int) = (0 until n).map { NodeId("$prefix-$it") }

    private data class MapSpec(
        val epoch: Long,
        val nodes: List<NodeId>,
        val vnodes: Int,
        val default: Int,
        val perKeyspace: Map<Long, Int> = emptyMap(),
    ) {
        fun build() = ShardMap(
            Epoch(epoch),
            ShardCounts(default, perKeyspace.mapKeys { Keyspace(it.key) }),
            RingAssignment(nodes.toSet(), vnodes),
        )
    }

    // ---- JSON helpers (no external dependency) ----------------------------------------------

    private fun hex(b: ByteArray) = b.joinToString("") { "%02x".format(it) }
    private fun q(s: String) = buildString {
        append('"')
        for (c in s) when {
            c == '"' -> append("\\\"")
            c == '\\' -> append("\\\\")
            c.code < 0x20 || c.code > 0x7e -> append("\\u%04x".format(c.code))
            else -> append(c)
        }
        append('"')
    }
    private fun strs(l: List<String>) = l.joinToString(",", "[", "]") { q(it) }
    private fun ints(l: Collection<Int>) = l.joinToString(",", "[", "]")

    private fun specJson(s: MapSpec) = buildString {
        append("{\"epoch\":${s.epoch},\"nodes\":${strs(s.nodes.map { it.value })},\"vnodes\":${s.vnodes},")
        append("\"defaultShards\":${s.default},\"perKeyspaceShards\":{")
        append(s.perKeyspace.entries.joinToString(",") { "\"${it.key}\":${it.value}" })
        append("}}")
    }

    // ---- generator --------------------------------------------------------------------------

    private fun generate(): String {
        val sb = StringBuilder()
        sb.append("{\n")
        sb.append("\"version\":1,\n")
        sb.append(
            "\"description\":\"Golden vectors for the lockers ring (sharding-core). Hashes/int64 values are decimal strings " +
                "(signed, as Kotlin Long). Owners are indexes into the case's nodes array. Node/key encodings: " +
                "hash input = keyspace(8B BE) ++ shard(4B BE) for assignment; keyspace(8B BE) ++ key for partition; " +
                "vnode = utf8(node) ++ '#' ++ vnode(4B BE).\",\n"
        )

        // 1. hash vectors
        val hashInputs = listOf(
            ByteArray(0), "a".encodeToByteArray(), "foobar".encodeToByteArray(),
            keyspaceTag(0), keyspaceTag(1), keyspaceTag(-1), keyspaceTag(Long.MIN_VALUE),
            intBytes(0) + intBytes(Int.MAX_VALUE), "node-0#".encodeToByteArray() + intBytes(7),
            ByteArray(256) { it.toByte() },
        )
        sb.append("\"hash\":[")
        sb.append(hashInputs.joinToString(",") { "{\"inputHex\":\"${hex(it)}\",\"fnv1a64\":\"${fnv1a64(it)}\"}" })
        sb.append("],\n")
        val mixInputs = listOf(0L, 1L, -1L, Long.MIN_VALUE, Long.MAX_VALUE, 0x1234_5678_9ABC_DEF0L)
        sb.append("\"mix64\":[")
        sb.append(mixInputs.joinToString(",") { "{\"in\":\"$it\",\"out\":\"${mix64(it)}\"}" })
        sb.append("],\n")
        sb.append("\"tags\":[")
        sb.append(listOf(0L, 1L, 30L, -1L, Long.MAX_VALUE).joinToString(",") { "{\"keyspace\":$it,\"tagHex\":\"${hex(keyspaceTag(it))}\"}" })
        sb.append("],\n")

        // 2. shard-count parsing
        val specs = listOf("", "  ", "1=512,30=128", " 1 = 64 , 2=8 ", "1=512,,30=128", "1=", "x=10", "1=0", "1:10", "1=2=3", "1=-4")
        sb.append("\"shardCountParse\":[")
        sb.append(specs.joinToString(",") { spec ->
            val r = runCatching { ShardCounts.parse(256, spec) }
            if (r.isSuccess) {
                val c = r.getOrThrow()
                "{\"default\":256,\"spec\":${q(spec)},\"ok\":true,\"perKeyspace\":{" +
                    c.perKeyspace.entries.sortedBy { it.key.value }.joinToString(",") { "\"${it.key.value}\":${it.value}" } + "}}"
            } else {
                "{\"default\":256,\"spec\":${q(spec)},\"ok\":false}"
            }
        })
        sb.append("],\n")

        // 3. ring assignment (level 2): shard -> owner for each keyspace
        class RingCase(val name: String, val nodes: List<NodeId>, val vnodes: Int, val shards: Int)
        val ringCases = listOf(
            RingCase("single-node", nodes("only"), 128, 64),
            RingCase("three-nodes-1-vnode", numbered("node", 3), 1, 128),
            RingCase("three-nodes-16-vnodes", numbered("node", 3), 16, 256),
            RingCase("three-nodes-default-vnodes", numbered("node", 3), RingAssignment.DEFAULT_VNODES, 256),
            RingCase("eight-nodes-default-vnodes", numbered("node", 8), RingAssignment.DEFAULT_VNODES, 512),
            RingCase("statefulset-5", numbered("lockers", 5), 64, 256),
            RingCase("gateways-shuffled-order", nodes("gw-2", "gw-0", "gw-1"), 32, 256),
            RingCase("unicode-node-ids", nodes("nöde-é", "节点-1", "node-\uD83D\uDE00", "z"), 16, 256),
        )
        sb.append("\"assignments\":[\n")
        sb.append(ringCases.joinToString(",\n") { c ->
            val ring = RingAssignment(c.nodes.toSet(), c.vnodes)
            val idx = c.nodes.withIndex().associate { it.value to it.index }
            val rows = keyspaces.joinToString(",") { ks ->
                "{\"keyspace\":${ks.value},\"owners\":${ints((0 until c.shards).map { idx.getValue(ring.owner(ks, ShardId(it))) })}}"
            }
            "{\"name\":${q(c.name)},\"nodes\":${strs(c.nodes.map { it.value })},\"vnodes\":${c.vnodes},\"shards\":${c.shards},\"keyspaces\":[$rows]}"
        })
        sb.append("\n],\n")

        // 4. full routing (level 1 + 2): key -> shard -> owner
        sb.append("\"keys\":${strs(keys.map { hex(it) })},\n")
        val routeCases = listOf(
            "rooms-3-nodes" to MapSpec(1, numbered("node", 3), 128, 64, mapOf(1L to 256, 30L to 16)),
            "rooms-5-nodes-uniform" to MapSpec(7, numbered("lockers", 5), 64, 1024),
            "rooms-single-shard" to MapSpec(1, numbered("node", 4), 128, 1),
            "session-ring-separate-pool" to MapSpec(3, numbered("gw", 3), 128, 64, mapOf(-1L to 512)),
            "session-ring-same-nodes-different-counts" to MapSpec(3, numbered("node", 3), 128, 64, mapOf(-1L to 33)),
        )
        sb.append("\"routing\":[\n")
        sb.append(routeCases.joinToString(",\n") { (name, spec) ->
            val map = spec.build()
            val idx = spec.nodes.withIndex().associate { it.value to it.index }
            val rows = keyspaces.joinToString(",") { ks ->
                val shards = keys.map { map.shard(ks, it).value }
                val owners = keys.map { idx.getValue(map.owner(ks, it)) }
                "{\"keyspace\":${ks.value},\"shardCount\":${map.counts.forKeyspace(ks)},\"shards\":${ints(shards)},\"owners\":${ints(owners)}}"
            }
            "{\"name\":${q(name)},\"map\":${specJson(spec)},\"keyspaces\":[$rows]}"
        })
        sb.append("\n],\n")

        // 5. movement: which shards / keys change owner between two epochs
        class Move(val name: String, val from: MapSpec, val to: MapSpec)
        val base = numbered("node", 5)
        val counts = mapOf(1L to 128, -1L to 64)
        val movements = listOf(
            Move("add-node", MapSpec(1, base, 128, 64, counts), MapSpec(2, base + NodeId("node-5"), 128, 64, counts)),
            Move("remove-node-middle", MapSpec(2, base + NodeId("node-5"), 128, 64, counts),
                MapSpec(3, (base + NodeId("node-5")).filter { it.value != "node-2" }, 128, 64, counts)),
            Move("remove-down-to-one", MapSpec(1, numbered("node", 3), 128, 64, counts), MapSpec(2, nodes("node-1"), 128, 64, counts)),
            Move("epoch-bump-no-change", MapSpec(3, base, 128, 64, counts), MapSpec(4, base, 128, 64, counts)),
            Move("repartition-grow-keyspace-1", MapSpec(4, base, 128, 64, counts), MapSpec(5, base, 128, 64, mapOf(1L to 256, -1L to 64))),
            Move("repartition-shrink-keyspace-1", MapSpec(5, base, 128, 64, mapOf(1L to 256, -1L to 64)), MapSpec(6, base, 128, 64, counts)),
            Move("vnode-count-change", MapSpec(1, base, 128, 64, counts), MapSpec(2, base, 64, 64, counts)),
            Move("replace-node", MapSpec(1, base, 128, 64, counts), MapSpec(2, base.filter { it.value != "node-3" } + NodeId("node-9"), 128, 64, counts)),
            Move("session-ring-add-gateway", MapSpec(1, numbered("gw", 3), 128, 64, mapOf(-1L to 128)), MapSpec(2, numbered("gw", 4), 128, 64, mapOf(-1L to 128))),
        )
        sb.append("\"movements\":[\n")
        sb.append(movements.joinToString(",\n") { m ->
            val from = m.from.build()
            val to = m.to.build()
            val rows = keyspaces.joinToString(",") { ks ->
                val movedShards = to.movedShards(from, ks).map { it.value }.sorted()
                val movedKeys = keys.indices.filter { from.owner(ks, keys[it]) != to.owner(ks, keys[it]) }
                "{\"keyspace\":${ks.value},\"movedShards\":${ints(movedShards)},\"movedKeys\":${ints(movedKeys)}}"
            }
            "{\"name\":${q(m.name)},\"from\":${specJson(m.from)},\"to\":${specJson(m.to)},\"keyspaces\":[$rows]}"
        })
        sb.append("\n]\n}\n")
        return sb.toString()
    }

    @Test
    fun `golden ring vectors are stable and committed`() {
        val generated = generate()
        assertThat(generate()).isEqualTo(generated) // generation itself is deterministic
        if (System.getenv("LOCKERS_UPDATE_GOLDEN") == "1" || !goldenFile.exists()) {
            goldenFile.parentFile.mkdirs()
            goldenFile.writeText(generated)
        }
        assertThat(goldenFile.readText()).isEqualTo(generated)
    }
}
