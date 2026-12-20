# Open decisions before any release

Status: releases on hold, everything local-only (user, 2026-12-20). Sources: the Lockers coordinator, the slowpostd coordinator, the Social agent (pending).

## Already public before the hold (cannot be undone)

- **ktcrypto:** 0.1.1 and 0.2.0 are on Maven Central. Tags v0.1.1 and v0.2.0 exist, main is pushed and PR #1 is open. Any change now has to be 0.2.1 or later.
- **ktbuf:** tags `v1.4.0` and `go/v1.4.0` are on GitHub, and `go/v1.4.0` is cached by proxy.golang.org. The Kotlin 1.4.0 Maven publish was cancelled before it ran, so it is not on Central. Branch `release/1.4.0` is pushed.
- **lockers:** branch `release/0.1.23` (ba6c1ae) is pushed and CI is green. There is no tag, and origin/main is still b7c2f38.

## ktcrypto

1. **X-Wing draft pin.** X-Wing is pinned to draft-connolly-cfrg-xwing-kem-11. Accept the risk that the format changes before the RFC, or gate it as experimental?
2. **Apple and desktop support.** On Apple, X-Wing needs iOS/macOS 26 at runtime (CryptoKit), and it is unavailable on Linux and Windows. Is that acceptable, and what is Slowpost's minimum iOS version?
3. **JS dependency.** Accept @noble/post-quantum 0.7.1 (pinned) as the vetted JS dependency?
4. **Android migration.** Android moved to bcprov-jdk18on 1.79, so rollgames/cardboard/client (on jdk15on) must migrate before adopting 0.2.x.
5. **Fullhouse pins.** Fullhouse fh builds of Lockers and Social strictly pin an fh ktcrypto (0.0.9-fh.*). Republishing them against a released ktcrypto is needed.
6. **Post-quantum signatures.** The policy is undecided. Sender signatures are P-256 only.
7. **Exact signature length.** ktcrypto ≥ 0.0.10 rejects signatures that are not exactly 64 bytes. The Go verifier now matches, and `signing-v1-cases.json` was regenerated (local release/0.1.23). Neither server's behaviour changes, because both already rejected other lengths up front. Confirm this.
8. **Which version Lockers requires.** Should Lockers require ktcrypto 0.1.1 (local release/0.1.23 does, non-strict) or 0.2.0?

## ktbuf

9. **Stream flow control.** Ship Kotlin 1.4.0 with flow control, where streams block instead of failing with RESOURCE_EXHAUSTED when a buffer fills? Every consumer would see the change. Browsers still fail past a 32 MiB buffer. The Go tag `go/v1.4.0` already has this behaviour, so the Kotlin 1.4.0 should match it rather than needing 1.4.1 for Go.
10. **Slowpost client alignment.** The Slowpost client is on Kotlin ktbuf 1.2.0 and Lockers on 1.1.12. Which version do they align to?
11. **`string.uri` in protoc-gen-kt.** protoc-gen-kt has no `string.uri` rule, so AssetRef.url only has max_len. Add `uri` support, which would need a protoc-gen-kt release?

## lockers

12. **Signing quirks ported from Kotlin.** Keep them for parity, or fix them in both servers? They are:
    - high-S signatures are accepted, so signatures are malleable;
    - unlocking a missing or already-unlocked scope skips the signature check;
    - the WatchSession open challenge signs raw bytes with no domain prefix.

    See `go/internal/signing/NOTES.md`.
13. **Owner-only access.** Owner-only access, with owner attestations, is Go-only, and the Kotlin server ignores the fields. Keep it Go-only, or port it to Kotlin?
    - Room reads are not session-gated by default: knowing the room id grants read access.
    - Private data relies on owner-only keyspaces plus client encryption.
    - The slowpostd coordinator raised that this depends on Social's keyspace-number policy, where keyspace 40 is only allowed in the account room. Accept that model?
14. **In-flight window.** The WatchSession window (24 frames, 1024 events, 16 MiB unacked) exists only in the Go server. Port it to Kotlin?
15. **Recipient resolution.** Go resolves recipients when delivery runs, so an unsubscribe while an event is queued is honoured. Kotlin resolves them at commit. Accept this as a Go-only divergence?
16. **Injectable clock.** The connector's `clock` parameter for session proofs and ack ages is in the local release/0.1.23 only. Ship it in 0.1.23?
17. **Binary compatibility.** The 0.1.22 JVM signatures were restored as hidden overloads. Only one internal `ShardedRoomServiceRpc` constructor is missing. Accept?
18. **Extension wakes across processes.** Without cluster mode, extension wakes don't NOTIFY across processes on Postgres. Should Lockers send NOTIFY for `HostDeps.Wake` in non-cluster Postgres mode, or keep "multiple processes require cluster"?
19. **Public idle API.** There is no public idle/quiesce API. Expose the internal `Host.waitIdle` barrier (currently test-only) as `lockerstest` or `Host` API for extension tests?
20. **Go module tags.** Tag the Go module as `go/vX.Y.Z` in step with the Kotlin version (for example `go/v0.1.23`)?
21. **Kotlin server change in 0.1.23.** The Kotlin server changes in 0.1.23 (due-time timers, NOTIFY wakes, daily cleanup, plus the retry-skip fix). Release it as-is?
22. **Fullhouse ktcrypto runtime gap.** Fullhouse compiles against ktcrypto 0.0.9 but would run on 0.1.1. Bump Fullhouse's catalog together with the Lockers release?

## social

23. **No Go release.** Social Go has no release tag, and go/social isn't on main.
24. **login-v2 questions.** The open questions in social/docs/go/login-v2.md need explicit decisions.
25. **ContactsManager.isLoaded.** Pending on fix/contacts-loaded.
26. **Device testing.** The login-v2 passkey and secret-storage adapters have not been run on real devices or browsers.
27. **Remote-content downloads.** Downloads are unauthenticated: the id is the capability. Slowpost's photo and avatar media classes and their production configuration are undefined.
28. **Signature label 8.** Label 8 = Slowpost letter. Confirm it is frozen.
29. (Additional items from the Social agent, pending.)

## slowpost

30. **Removal after the cutoff.** A sender's removal after the cutoff isn't enforced; only clients filter it (ADR-016, against PDL-015).
31. **Release window.** ARCHITECTURE.md's release-window question: what may change after collection.
32. **Region or timezone change.** A change must not yield two deliveries in one day. Re-registration semantics are still open, and routes don't rotate yet.
33. **Daily pack.** The daily pack (PDL-024) isn't built.
34. **Mailbox limits.** 4096 letters and 32 MiB per mailbox per day, and 256 KiB per letter. These need product sign-off against PDL-021.
35. **Client store schemas.** They were changed in place, so they need freezing and a migration policy.
36. **Config convention.** The convention is now YAML plus environment overrides. Confirm.
37. **Docker build context.** It needs the sibling kitkit, social and ktbuf checkouts until they are tagged.
38. **Production infrastructure.** Not yet provisioned:
    - CloudFront plus the release-gate function;
    - the S3 ListBucket grant for the origin access control;
    - publication signing keys and their rotation;
    - the login identifier HMAC key.
39. **Mailbox keys.** There is no key rotation or forward secrecy yet; mailbox keys are long-lived.
40. **UX.**
    - An already-claimed invite shows "invalid or expired".
    - Failed photo downloads retry with no limit.
41. **Integration branch.** slowpostd/mail is local only.
