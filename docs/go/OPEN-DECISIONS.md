# Open decisions before any release

Status: releases on hold, everything local-only (user, 2026-12-20). Sources: the Lockers coordinator, the slowpostd coordinator, the Social agent. Last checked against the repos on 2026-12-20. Nothing has been pushed since the hold began.

Full House is out of scope (user, 2026-12-20): no agent fixes or builds fh. Consumers publish local builds to Maven Local through a Gradle init script, with versions that name the commit. That makes #5, #22 and S-m moot for Slowpost; they still apply to Fullhouse itself.

## Already public before the hold (cannot be undone)

- **ktcrypto:** 0.1.1 and 0.2.0 are on Maven Central. Tags v0.1.1 and v0.2.0 exist, main is pushed (origin/main is 4 commits ahead of the local main checkout) and PR #1 is open. Any change now has to be 0.2.1 or later.
- **ktbuf:** tags `v1.4.0` and `go/v1.4.0` are on GitHub, and `go/v1.4.0` is cached by proxy.golang.org. The Kotlin 1.4.0 Maven publish was cancelled before it ran, so it is not on Central. Branch `release/1.4.0` is pushed. ktbuf main equals origin/main at c4d5c32.
- **lockers:** branch `release/0.1.23` (ba6c1ae) is pushed and CI is green. There is no tag, and origin/main is still b7c2f38. Local kitkit main is about 100 commits ahead of origin and unpushed. It holds the Go server and these docs, but not release/0.1.23 (see #42).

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
10. **Slowpost client alignment.** The Slowpost client is on Kotlin ktbuf 1.2.0, ktcrypto 0.2.0 and ktstore 0.2.8. Lockers' Kotlin side is on ktbuf 1.1.12 and ktcrypto 0.1.1 (release/0.1.23). Kotlin ktbuf 1.4.0 is unreleased (#9). Which ktbuf and ktcrypto versions does everything align to for the release? See also #8 and #42.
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
    - The slowpostd coordinator raised that this depends on Social's keyspace-number policy, where keyspace 40 is only allowed in the account room. *Accepted by S-n.*
14. **In-flight window.** The WatchSession window (24 frames, 1024 events, 16 MiB unacked) exists only in the Go server. Port it to Kotlin?
15. **Recipient resolution.** Go resolves recipients when delivery runs, so an unsubscribe while an event is queued is honoured. Kotlin resolves them at commit. Accept this as a Go-only divergence?
16. **Injectable clock and account-switch API.** The connector's `clock` parameter (release/0.1.23) and the account-switch API (`clearForAccountSwitch`, `pendingWrites`/`awaitWritesSettled`, the server-destroying `clearLocalState`, from S-l; feat/connector-account-clear at 78de327) are local only. Ship both in 0.1.23?
17. **Binary compatibility.** The 0.1.22 JVM signatures were restored as hidden overloads. Only one internal `ShardedRoomServiceRpc` constructor is missing. Accept?
18. **Extension wakes across processes.** Without cluster mode, extension wakes don't NOTIFY across processes on Postgres. Should Lockers send NOTIFY for `HostDeps.Wake` in non-cluster Postgres mode, or keep "multiple processes require cluster"?
19. **Public idle API.** There is no public idle/quiesce API. Expose the internal `Host.waitIdle` barrier (currently test-only) as `lockerstest` or `Host` API for extension tests?
20. **Go module tags.** Tag the Go module as `go/vX.Y.Z` in step with the Kotlin version (for example `go/v0.1.23`)?
21. **Kotlin server change in 0.1.23.** The Kotlin server changes in 0.1.23 (due-time timers, NOTIFY wakes, daily cleanup, plus the retry-skip fix). Release it as-is?
22. **Fullhouse ktcrypto runtime gap.** Fullhouse compiles against ktcrypto 0.0.9 but would run on 0.1.1. Bump Fullhouse's catalog together with the Lockers release? *(Moot for Slowpost: Full House is out of scope.)*
42. **One Lockers line for the release.** The Lockers work sits on two local lines:
    - kitkit `main` (af8397d+) holds the Go server and these docs. The Slowpost server builds from it through a `replace ../../kitkit/go`.
    - `feat/connector-account-clear` (78de327) holds release/0.1.23 plus the S-l connector work. The Slowpost and Social clients use it.

    The feature branch is 18 commits ahead of main and 6 docs-only commits behind it. Main lacks the release/0.1.23 changes, including the Go VerifyP256 exactly-64-bytes check from #7. Merging the feature branch into main locally would give one line that carries both; it needs no decision beyond #20/#21. Should it be merged now?

## social

23. *See S-a (decided). go/social is local only, at b148ce4, with no remote branch.* **No Go release.** Social Go has no release tag, and go/social isn't on main.
24. *See S-b (decided).* **login-v2 questions.** The open questions in social/docs/go/login-v2.md need explicit decisions.
25. ~~**ContactsManager.isLoaded.**~~ Resolved in social go/social afe4fef: it is true once the server confirms the account-room subscription, and it resets on stop and on account change.
26. **Device testing.** The login-v2 passkey and secret-storage adapters, and the new IosGoogleSignInClient, have not been run on real devices or browsers.
27. *Answered and implemented by S-i (per-upload pseudonym owner, a5a3f6f).* **Remote-content downloads.** Downloads are unauthenticated: the id is the capability. Slowpost's photo and avatar media classes and their production configuration are undefined.
28. ~~**Signature label 8.**~~ **DECIDED:** frozen (label 8 = Slowpost letter).
29. **Social's own list (S-a … S-o).** Implementation state is on go/social (b148ce4):
    - **S-a. Go module release shape.** Merge go/social into main, then tag `go/vX.Y.Z` (the same scheme as #20)? What is the first version? This also covers #23. → **DECIDED (2026-12-20):** merge go/social to main and tag `go/vX.Y.Z`, starting at `go/v0.1.0`, once the hold lifts.
    - **S-b. login-v2 questions** (expands #24): → **DECIDED:** recovery is a user-held recovery code, added as a new non-custodial unlock kind, and is required before real private mail. (6), a compromised key removing unlock methods, is accepted for v1. (3) is resolved by ktcrypto 0.1.1. **Implemented** (8b53247): `SetRecoveryCode` and `RecoverWithCode`, with `SignInResult.Refused`. Slowpost's client hasn't adopted it yet, because that needs UI.
      - (5) trusted-device transfer and independent recovery, for example a recovery-code UnlockKind. The handoff requires an explicit recovery decision before real private correspondence.
      - (6) a compromised account key can remove wrappers. Accept this, or add out-of-band notification to other devices?
      - (3) is resolved by ktcrypto 0.1.1. Record it as decided.
    - **S-c. HMAC identifier secret.** Login subjects at rest are an HMAC under a deployment secret, and losing that secret orphans every binding. Decide who holds it, how it rotates (the record format is versioned), and how it is backed up. Related to #38. → **DECIDED:** the secret lives in the deployment's secret manager with a sealed offline backup. It rotates by version, with re-hashing at the next login.
    - **S-d. Blocking.** Blocking is client-only. A blocked profile can still read later public disclosures, including avatar keys. Accept this, or design audience-scoped encrypted disclosures? → **DECIDED:** keep for v1. Future design: a public identifier used only to establish a connection, then a separate profile per relationship.
    - **S-e. Profile-key rotation.** It is impossible today, because the key is the profile id. Accept this, or design a re-verification path? → **DECIDED:** no profile-key rotation, since per-relationship profiles will contain a compromise.
    - **S-f. Open keyspace 3.** Keyspace 3 is open: knowing a profile id grants read access to its disclosures and avatar content keys. Confirm the profile id is meant to be the capability. Linked to S-d. → **DECIDED:** keep for v1; the profile id is the read capability. See S-d.
    - **S-g. Rooms Join parity** (custodial, excluded from Slowpost). Go ports three Kotlin behaviours: an expired code returns EXPIRED where Kotlin production returns INVALID_CODE, a retry spends a use, and expired codes aren't deleted. Keep them, or fix them in both servers? → **DECIDED:** fix in Go only. An expired code returns INVALID_CODE, an idempotent retry doesn't spend a use, and expired codes are deleted lazily. **Implemented** (b295c6f).
    - **S-h. Security: protoc-gen-kt `toString()` prints private and content keys.** The fix is on protoc-gen-kt `security/redact-bytes-tostring` (47252c3; 5326163 is pinned). Shipping it needs a generator release and a Fullhouse `protocGenKt` pin bump. **This is a security fix to prioritise when the hold lifts.** → **DECIDED: do not release.** The generator stays content-agnostic. Keep secrets out of logs at the source: don't log these protos, and wrap secret bytes in redacting types. **Done in Social** (eb4e4d7): a secret-logging audit, status-only `TransferRejectedException` with no URL, redacting types and leak guards. The debug locker dump always redacts keyspaces 1, 2, 8, 10 and 40 (204ea7d).
    - **S-i. Remote content in production.** It needs an owner hook binding finalize and extend to the uploader, the production content classes, CDN or signed-URL delivery, and the S3 bucket policy. Merged with #27. → **DECIDED:** bind each upload to a per-upload pseudonym held by the client, not the account (option c). **Implemented** (a5a3f6f): `ContentBase.Owner` is removed and old clients are refused. CDN or signed-URL delivery, the bucket policy and the access-log policy are still open under #38.
      - **Privacy trade-off** (found in slowpostd's production-storage run): with the owner hook set, every content row names the uploading account, which conflicts with ADR-016's "nothing links two people". Options:
        - (a) Owner-bound uploads: finalize and extend are bound to the uploader, and each row links the asset to an account.
        - (b) Anonymous, capability-only uploads (today): anyone holding the upload capability can finalize or extend it.
        - (c) A per-upload pseudonymous owner, for example a hash of a client-held secret. Finalize stays bound to whoever made the reservation, without naming the account. This needs a small Social change.
      - **Permanent URLs:** photo URLs are fixed inside signed letters, so a retired CDN hostname must keep serving.
      - **Access logs:** CDN and S3 access logs can link the uploader's IP to the recipients' IPs. Decide log retention and redaction.
    - **S-j. Locker bodies and the Kotlin server.** Locker bodies are plaintext plus a signature; AES-GCM sealed mode is deferred. Account-room secrets rely on their own encryption plus owner-only access, which only the Go server enforces. The Kotlin server serves them to anyone. Is the Kotlin server still a supported deployment target for Social? Ties to #13. → **DECIDED:** Social with private data runs only on the Go server. The Kotlin server stays for existing Fullhouse use.
    - **S-k. Avatars for v1.** The app does resizing and EXIF orientation, room avatars stay legacy plaintext URLs, and there is no avatar watch use case. Accept for v1? → **DECIDED:** accepted for v1 as is.
    - **S-l. Connector account switch.** The connector has no cache-clear API for switching accounts; Social stops and recreates the client. Add one? → **DECIDED and implemented, local only.** Lockers: `clearForAccountSwitch()` (f5622fe), plus `pendingWrites`/`awaitWritesSettled` and a server-destroying `clearLocalState` launch recovery (78de327), on feat/connector-account-clear. Social adopted it in sign-out (fc86fa3, cfd5d9c). Shipping it is #16.
    - **S-m. Fullhouse readAuthority.** Fullhouse's `LockersClient.create` needs `readAuthority` (Social's key sources) to work against a Go server, and the consumer checks haven't been run. Ties to #22. → **DECIDED:** this waits until Fullhouse moves to the Go server. *(Moot for Slowpost.)*
    - **S-n. Keyspace 40 owner-only.** Social's policy makes keyspace 40 (Slowpost mail state) owner-only, which puts consumer knowledge inside Social's set, under the rule that keyspace 40 is used only in the account room. Keep this model, or have consumers supply their own policy? Ties to #13. → **DECIDED:** Social owns the owner-only keyspace list, and keyspace 40 stays in it.
    - **S-o. Cross-platform social login.** `:login-v2-platform` has no Google sign-in on iOS and no Apple sign-in on Android. The server already verifies both issuers. Decide whether each is needed for v1, and if so how: → **DECIDED:** add Google sign-in on iOS. There will be no Apple sign-in on Android. **Google on iOS is implemented** (IosGoogleSignInClient).
      - Google on iOS: through the Google Sign-In SDK, or through ASWebAuthenticationSession with OIDC.
      - Apple on Android: through Apple's web flow, which needs a services ID and a return URL.

## slowpost

30. **Removal after the cutoff.** A sender's removal after the cutoff isn't enforced; only clients filter it (ADR-016, against PDL-015).
31. **Release window.** ARCHITECTURE.md's release-window question: what may change after collection.
32. **Region or timezone change.** *Largely done* (slowpost main, RegionChangeLargeTest): an address moves with the zone, the old address retires only after its last day has published, and there is never more than one delivery per local day. **Still open:** rotating an address without a move.
33. **Daily pack.** The daily pack (PDL-024) isn't built.
34. **Mailbox limits.** 4096 letters and 32 MiB per mailbox per day, and 256 KiB per letter. These need product sign-off against PDL-021.
35. ~~**Client store schemas.**~~ **DECIDED (user, 2026-12-20):** the client database is unreleased. Definitions change in place, with no migrations until the first release, and the app resets an unreadable database in every build for now. At the first release Slowpost adopts ktstore's migration plugin; 44c6d06 shows how.
36. **Config convention.** The convention is now YAML plus environment overrides. Confirm.
37. **Docker build context.** It needs the sibling kitkit, social and ktbuf checkouts until they are tagged.
38. **Production infrastructure.** Not yet provisioned:
    - CloudFront plus the release-gate function;
    - the S3 ListBucket grant for the origin access control;
    - publication signing keys and their rotation;
    - the login identifier HMAC key.
39. **Mailbox keys.** There is no key rotation or forward secrecy yet; mailbox keys are long-lived.
40. **UX.**
    - An already-claimed invite shows "invalid or expired". This is UI and is deferred.
    - Failed photo downloads still retry with no limit.
41. ~~**Integration branch.**~~ **RESOLVED:** slowpostd/mail is merged into slowpost local main (d928f2b, 34 ahead of origin, never pushed). The user wants all work on main.
43. **Mail archive (record).** A full history on any device comes from a per-day archive in owner-only keyspace 40 (ADR-016, 6e3be68), and the catch-up cap is gone. No decision needed.
44. **Keyspace 41.** Slowpost uses keyspace 40 (owner-only, redacted in the dump, sealed with the account's protect key) and 41 (the friend-reply rendezvous, sealed to the recipient's mailbox key, not owner-only, not redacted). Should 41 be listed in Social's keyspaces doc?
45. **Delivery path (record).** Opening mail and catching up make zero API, Social or Lockers calls, which per-path request counts assert. Address upkeep runs separately (MailUpkeep, every 15 minutes). No decision needed.
46. ~~**Social profiles-loaded bug.**~~ `MyProfilesManagerImpl` reported profiles loaded before they arrived. **Fixed in Social** (bf2efb8, merged 3d934f9 on go/social). Slowpost's workaround that depends on Social keyspace 2 can now be removed.
47. **Sign-out discards unsent letters.** A confirmed sign-out discards unsent outbox letters (Social's `discardPendingChanges`). This needs product sign-off.
48. **Backups (record).** Backups run at launch and every 15 minutes.
49. **Push at release.** Slowpost has no push token, so the account-switch push-rotation hook is empty. Push for the release isn't built.
50. **Recovery code in Slowpost.** Social has the recovery code (S-b), but Slowpost's client hasn't adopted it, because that needs UI. Per S-b it is required before real private mail.

## Still open (as of 2026-12-20)

Items whose only remaining relevance is Fullhouse are marked *(fh)*. Full House is out of scope for now.

**ktcrypto**
1. X-Wing draft-11 pin: accept the format risk, or gate it as experimental?
2. X-Wing needs iOS/macOS 26 and isn't available on Linux or Windows. Acceptable? What is Slowpost's minimum iOS version?
3. Accept @noble/post-quantum 0.7.1 as the JS dependency?
4. cardboard/client must move from bcprov-jdk15on to jdk18on before adopting 0.2.x.
5. Republish the fh Lockers and Social builds against a released ktcrypto. *(fh)*
6. Post-quantum signature policy (senders sign with P-256 only today).
7. Confirm the exactly-64-byte signature rule.
8. Should Lockers require ktcrypto 0.1.1 or 0.2.0?

**ktbuf**
9. Ship Kotlin 1.4.0 with stream flow control, to match go/v1.4.0?
10. One ktbuf and ktcrypto version for Slowpost and Lockers (Slowpost: ktbuf 1.2.0 and ktcrypto 0.2.0; Lockers: ktbuf 1.1.12 and ktcrypto 0.1.1).
11. Add `string.uri` to protoc-gen-kt, which would need a generator release?

**lockers**
12. Signing quirks (high-S, unchecked unlock of a missing scope, no domain prefix on the WatchSession challenge): keep them for parity, or fix them in both servers?
13. Owner-only access outside Social: keep it Go-only, or port it to Kotlin?
14. Port the WatchSession in-flight window to Kotlin?
15. Accept that Go resolving recipients at delivery time is a Go-only divergence?
16. Ship the connector `clock` parameter and the S-l account-switch API in 0.1.23?
17. Accept the one missing internal `ShardedRoomServiceRpc` constructor in the binary-compatibility check?
18. NOTIFY extension wakes across processes in non-cluster Postgres, or require cluster mode for multiple processes?
19. Expose `Host.waitIdle` as a public test or Host API?
20. Tag the Go module as `go/vX.Y.Z`, in step with the Kotlin version?
21. Release the 0.1.23 Kotlin server changes as they are?
22. Bump Fullhouse's ktcrypto alongside Lockers. *(fh)*
42. Merge feat/connector-account-clear into kitkit main now, so there is one Lockers line?

**social**
26. Run the login-v2 passkey, secret-storage and iOS Google sign-in adapters on real devices and browsers.

**slowpost**
30. Enforce a sender's removal after the cutoff on the server (ADR-016 against PDL-015)?
31. Release window: what may change after collection?
32. Rotating an address without a move.
33. The daily pack (PDL-024) isn't built.
34. Product sign-off on the mailbox limits (4096 letters and 32 MiB per day, 256 KiB per letter).
36. Confirm the config convention: YAML plus environment overrides.
37. The Docker build context needs sibling checkouts until the libraries are tagged.
38. Production infrastructure: CloudFront and the release gate, the S3 grant, publication signing keys, the login HMAC key, CDN/signed URLs, and access-log retention.
39. Mailbox key rotation and forward secrecy.
40. Bound the retries for failed photo downloads. The claimed-invite message is deferred UI.
44. List keyspace 41 (open, the friend-reply rendezvous) in Social's keyspaces doc?
47. Product sign-off: a confirmed sign-out discards unsent letters.
49. Push for the release isn't built (no push token yet).
50. Adopt the recovery code in Slowpost's client (UI); it is required before real private mail.
