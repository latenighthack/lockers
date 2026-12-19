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
    override suspend fun getLocker(request: GetLockerRequest): GetLockerResponse =
        super.getLocker(attestor?.getLocker(request) ?: request)
    override suspend fun getLockers(request: GetLockersRequest): GetLockersResponse =
        super.getLockers(attestor?.getLockers(request) ?: request)
    override suspend fun getAllLockers(request: GetAllLockersRequest): GetAllLockersResponse =
        super.getAllLockers(attestor?.getAllLockers(request) ?: request)
    override suspend fun subscribeAndSnapshot(request: SubscribeAndSnapshotRequest): SubscribeAndSnapshotResponse =
        super.subscribeAndSnapshot(attestor?.subscribeAndSnapshot(request) ?: request)
    override suspend fun subscription(request: SubscriptionRequest): SubscriptionResponse =
        super.subscription(attestor?.subscription(request) ?: request)
}
