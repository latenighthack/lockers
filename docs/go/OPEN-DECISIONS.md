# Open decisions before any release

Status: releases on hold, everything local-only (user, 2026-12-20). Sources: the Lockers coordinator, the slowpostd coordinator, the Social agent.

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
13. **Owner-only access.** *Partly decided (S-j): Social with private data is Go-only, so the Kotlin server doesn't need owner-only for Social. The Kotlin port is not needed for Social.* Owner-only access, with owner attestations, is Go-only, and the Kotlin server ignores the fields. Keep it Go-only, or port it to Kotlin?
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

23. *See S-a (decided).* **No Go release.** Social Go has no release tag, and go/social isn't on main.
24. *See S-b (decided).* **login-v2 questions.** The open questions in social/docs/go/login-v2.md need explicit decisions.
25. ~~**ContactsManager.isLoaded.**~~ Resolved in social go/social afe4fef: it is true once the server confirms the account-room subscription, and it resets on stop and on account change.
26. **Device testing.** The login-v2 passkey and secret-storage adapters have not been run on real devices or browsers.
27. *Answered by S-i (per-upload pseudonym owner).* **Remote-content downloads.** Downloads are unauthenticated: the id is the capability. Slowpost's photo and avatar media classes and their production configuration are undefined.
28. ~~**Signature label 8.**~~ **DECIDED:** frozen (label 8 = Slowpost letter).
29. **Social's own list (S-a … S-n):**
    - **S-a. Go module release shape.** Merge go/social into main, then tag `go/vX.Y.Z` (the same scheme as #20)? What is the first version? This also covers #23. → **DECIDED (2026-12-20):** merge go/social to main and tag `go/vX.Y.Z`, starting at `go/v0.1.0`, once the hold lifts.
    - **S-b. login-v2 questions** (expands #24): → **DECIDED:** recovery is a user-held recovery code, added as a new non-custodial unlock kind, and is required before real private mail. (6), a compromised key removing unlock methods, is accepted for v1. (3) is resolved by ktcrypto 0.1.1.
      - (5) trusted-device transfer and independent recovery, for example a recovery-code UnlockKind. The handoff requires an explicit recovery decision before real private correspondence.
      - (6) a compromised account key can remove wrappers. Accept this, or add out-of-band notification to other devices?
      - (3) is resolved by ktcrypto 0.1.1. Record it as decided.
    - **S-c. HMAC identifier secret.** Login subjects at rest are an HMAC under a deployment secret, and losing that secret orphans every binding. Decide who holds it, how it rotates (the record format is versioned), and how it is backed up. Related to #38. → **DECIDED:** the secret lives in the deployment's secret manager with a sealed offline backup. It rotates by version, with re-hashing at the next login.
    - **S-d. Blocking.** Blocking is client-only. A blocked profile can still read later public disclosures, including avatar keys. Accept this, or design audience-scoped encrypted disclosures? → **DECIDED:** keep for v1. Future design: a public identifier used only to establish a connection, then a separate profile per relationship.
    - **S-e. Profile-key rotation.** It is impossible today, because the key is the profile id. Accept this, or design a re-verification path? → **DECIDED:** no profile-key rotation, since per-relationship profiles will contain a compromise.
    - **S-f. Open keyspace 3.** Keyspace 3 is open: knowing a profile id grants read access to its disclosures and avatar content keys. Confirm the profile id is meant to be the capability. Linked to S-d. → **DECIDED:** keep for v1; the profile id is the read capability. See S-d.
    - **S-g. Rooms Join parity** (custodial, excluded from Slowpost). Go ports three Kotlin behaviours: an expired code returns EXPIRED where Kotlin production returns INVALID_CODE, a retry spends a use, and expired codes aren't deleted. Keep them, or fix them in both servers? → **DECIDED:** fix in Go only. An expired code returns INVALID_CODE, an idempotent retry doesn't spend a use, and expired codes are deleted lazily.
    - **S-h. Security: protoc-gen-kt `toString()` prints private and content keys.** The fix is on protoc-gen-kt `security/redact-bytes-tostring` (47252c3; 5326163 is pinned). Shipping it needs a generator release and a Fullhouse `protocGenKt` pin bump. **This is a security fix to prioritise when the hold lifts.** → **DECIDED: do not release.** The generator stays content-agnostic. Keep secrets out of logs at the source: don't log these protos, and wrap secret bytes in redacting types.
    - **S-i. Remote content in production.** It needs an owner hook binding finalize and extend to the uploader, the production content classes, CDN or signed-URL delivery, and the S3 bucket policy. Merged with #27. → **DECIDED:** bind each upload to a per-upload pseudonym held by the client, not the account (option c).
      - **Privacy trade-off** (found in slowpostd's production-storage run): with the owner hook set, every content row names the uploading account, which conflicts with ADR-016's "nothing links two people". Options:
        - (a) Owner-bound uploads: finalize and extend are bound to the uploader, and each row links the asset to an account.
        - (b) Anonymous, capability-only uploads (today): anyone holding the upload capability can finalize or extend it.
        - (c) A per-upload pseudonymous owner, for example a hash of a client-held secret. Finalize stays bound to whoever made the reservation, without naming the account. This needs a small Social change.
      - **Permanent URLs:** photo URLs are fixed inside signed letters, so a retired CDN hostname must keep serving.
      - **Access logs:** CDN and S3 access logs can link the uploader's IP to the recipients' IPs. Decide log retention and redaction.
    - **S-j. Locker bodies and the Kotlin server.** Locker bodies are plaintext plus a signature; AES-GCM sealed mode is deferred. Account-room secrets rely on their own encryption plus owner-only access, which only the Go server enforces. The Kotlin server serves them to anyone. Is the Kotlin server still a supported deployment target for Social? Ties to #13. → **DECIDED:** Social with private data runs only on the Go server. The Kotlin server stays for existing Fullhouse use.
    - **S-k. Avatars for v1.** The app does resizing and EXIF orientation, room avatars stay legacy plaintext URLs, and there is no avatar watch use case. Accept for v1? → **DECIDED:** accepted for v1 as is.
    - **S-l. Connector account switch.** The connector has no cache-clear API for switching accounts; Social stops and recreates the client. Add one? → **DECIDED: add a connector cache-clear API for account switch. Implemented locally as `LockersClient.clearForAccountSwitch()` in f5622fe on feat/connector-account-clear (off release/0.1.23), not yet released.**
    - **S-m. Fullhouse readAuthority.** Fullhouse's `LockersClient.create` needs `readAuthority` (Social's key sources) to work against a Go server, and the consumer checks haven't been run. Ties to #22. → **DECIDED:** this waits until Fullhouse moves to the Go server.
    - **S-n. Keyspace 40 owner-only.** Social's policy makes keyspace 40 (Slowpost mail state) owner-only, which puts consumer knowledge inside Social's set, under the rule that keyspace 40 is used only in the account room. Keep this model, or have consumers supply their own policy? Ties to #13. → **DECIDED:** Social owns the owner-only keyspace list, and keyspace 40 stays in it.
    - **S-o. Cross-platform social login.** `:login-v2-platform` has no Google sign-in on iOS and no Apple sign-in on Android. The server already verifies both issuers. Decide whether each is needed for v1, and if so how: → **DECIDED:** add Google sign-in on iOS. There will be no Apple sign-in on Android.
      - Google on iOS: through the Google Sign-In SDK, or through ASWebAuthenticationSession with OIDC.
      - Apple on Android: through Apple's web flow, which needs a services ID and a return URL.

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
