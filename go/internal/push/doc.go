// Package push implements the Push, PushGateway and PushAdmin services and
// BroadcastAdmin.Broadcast on top of the domain store's work queue.
//
// Port of the Kotlin server's services/push/v1 at b7c2f389. Design:
//
//   - A push is a store work item of kind "push" in partition "push/<backend>"
//     (unordered lane, tied to its session so DestroySession purges it).
//     ClaimDue leases it, RetryWork persists a concrete due time, ParkWork is the
//     dead letter, ReplayParked / DiscardParked are the explicit operator
//     actions. Nothing polls: workers subscribe to partition wakes and arm one
//     timer for store.NextDue.
//   - Providers (APNs, FCM, dev sink) classify every attempt as accepted,
//     rejected (optionally token-invalid) or retryable; the service turns that
//     into complete / invalidate+complete / park / retry exactly as Kotlin does.
//   - Tokens, payloads and message text are never logged.
package push
