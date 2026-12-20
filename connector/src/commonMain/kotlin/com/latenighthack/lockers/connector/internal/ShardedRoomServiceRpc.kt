package com.latenighthack.lockers.connector.internal

import com.latenighthack.ktbuf.bytes.toBase64String
import com.latenighthack.ktbuf.net.RpcClient
import com.latenighthack.lockers.room.v1.*

internal class ShardedRoomServiceRpc(
    rpcClient: RpcClient,
    private val attestors: () -> OwnerReadAttestor? = { null },
): RoomServiceRpc(rpcClient, { _, request ->
    val roomId = when (request) {
        is SubscribeAndSnapshotRequest -> request.roomId
        is PostLockerChangesRequest -> request.roomId
        is GetLockersRequest -> request.roomId
        is GetLockScopeRequest -> request.roomId
        is GetWriteOutcomeRequest -> request.roomId
        is SubscriptionRequest -> request.roomId
        is GetLockerRequest -> request.roomId
        is GetAllLockersRequest -> request.roomId
        is PostLockerChangeRequest -> request.roomId
        is DeleteLockerRequest -> request.roomId
        is LockLockerRequest -> request.roomId
        is UnlockLockerRequest -> request.roomId
        else -> null
    }

    roomId?.let { mapOf(Pair("rid", roomId.rawValue.toBase64String())) } ?: emptyMap()
}) {
    // Owner reads: with a RoomReadAuthority configured, reads and subscribes carry an owner
    // attestation and session proof. Without one, requests are sent unchanged.
    private val attestor: OwnerReadAttestor? get() = attestors()
    // Owner-only reads wait for a session (rather than going out without proof) and re-attest once
    // if the session was replaced before the server answered; see OwnerReadAttestor.
    override suspend fun getLocker(request: GetLockerRequest): GetLockerResponse =
        attestor?.getLocker(request) { super.getLocker(it) } ?: super.getLocker(request)
    override suspend fun getLockers(request: GetLockersRequest): GetLockersResponse =
        attestor?.getLockers(request) { super.getLockers(it) } ?: super.getLockers(request)
    override suspend fun getAllLockers(request: GetAllLockersRequest): GetAllLockersResponse =
        attestor?.getAllLockers(request) { super.getAllLockers(it) } ?: super.getAllLockers(request)
    override suspend fun subscribeAndSnapshot(request: SubscribeAndSnapshotRequest): SubscribeAndSnapshotResponse =
        super.subscribeAndSnapshot(attestor?.subscribeAndSnapshot(request) ?: request)
    override suspend fun subscription(request: SubscriptionRequest): SubscriptionResponse =
        super.subscription(attestor?.subscription(request) ?: request)
}
