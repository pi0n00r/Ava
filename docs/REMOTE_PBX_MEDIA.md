# Outbound calling and remote PBX media

This implementation restores the outbound safety and remote-media work withdrawn
from the reduced v7.7.6.1 release. It is a source candidate; it does not certify
a running PBX or change a call-qualified release marker.

## Delivery configuration

Set AAVA_REMOTE_MEDIA_MODE to local for a shared local sounds directory, shared
for a real shared filesystem with a remote PBX, or http for authenticated HTTP
pull. A remote ASTERISK_HOST with no selected delivery mode fails Start rather
than assuming an Admin-local upload is playable by Asterisk.

For HTTP delivery, set AAVA_PBX_MEDIA_BASE_URL to the Admin URL reachable by the
PBX, including /api/pbx-media. Keep AAVA_PBX_MEDIA_SIGNING_KEY in the protected
project .env. Use a randomly generated key of at least 32 bytes. Deleting a managed signing key through Admin leaves a blank revocation binding so the container cannot reuse its startup key. Before changing the ARI endpoint or principal, settle all retained probes against
the original PBX and principal. Then recreate Admin. If the target has already
changed, restore the original connection to settle its records. If that is not
possible, preserve the unresolved records and leave Start blocked; an early 404
on the new target is not cleanup evidence. After a media key/URL change, reselect
or upload the recordings so their stored URIs use the current configuration.
Do not publish signed URLs. Standard Admin startup provisions data/pbx-probes
for its runtime user and preserves retained probe records and custom defaults.

Uploads remain authenticated Admin actions. PBX fetches accept only the exact
content-addressed path and its signature, return the verified bytes, and have
a 300-second immutable private cache lifetime. Modified files invalidate their
old URI. WAV uploads are converted to 8 kHz mu-law. Remote prompts are limited
to 20 seconds to fit the existing 30-second playback confirmation window.

## Start and call admission

Start verifies enabled consent and voicemail recordings for the selected mode.
HTTP mode uses a no-dial Local channel to prove that the PBX can retrieve a signed
marker, then observes playback of the saved URI on a holding bridge. Shared mode
verifies PBX playback without the HTTP marker. Local mode validates the files on
the local shared sounds filesystem and does not create an ARI probe. Probes have their own Stasis app and exact
resource IDs; they never issue /dial. Each prompt completes cleanup before the
next prompt begins. The entire two-prompt Start has a 100-second deadline.

Persistent records precede remote creates. A lost response remains uncertain.
A positive delete acknowledgement, an exact no-create refusal, or a terminal
playback event is retained before absence can settle that uncertainty. Restart
recovery uses those records; an early 404 alone cannot clear an ambiguous create.
Do not delete unresolved probe records to force a campaign to start.

Filesystem workers have bounded capacity and deadlines. A timed-out operation
continues to own its slot and journal lock until it really finishes. The Admin
event loop remains available; no ARI create follows an uncommitted ownership
record. Bounded daemon workers do not keep the process alive at shutdown; durable journals remain for recovery. Media locks and hashes are acquired before the SQLite writer transaction; the final configuration read is limited by the same admission deadline.

The scheduler revalidates the exact campaign, route, lead, lease and attempt
after endpoint preparation. A paused, modified, expired or superseded selection
does not dial. An unfinished attempt cannot be re-leased after restart.
Settlement retries retain that attempt while other scheduler maintenance runs.

After answer, mandatory routing, consent and voicemail controls are read back.
Unverified controls prevent AI attachment or voicemail. Verified scheduled
identity wins over stale ARI metadata. Returning Stasis entries wait for the
whole previous setup and cleanup; wrapper timeout cannot release a still-running
PBX operation. Removed sessions are never recreated by metadata hydration.

## Required deployment acceptance

Use a verified PVE snapshot and the established GPU Kokoro/STT contract.
First qualify a cold fetch, then two overlapping playbacks of the same uncached
URI, and confirm exact probe cleanup with zero calls before and after.

The known Asterisk 22 same-URI cold-fetch race is a separate PBX gate. A warm
cache, prefetch, different URLs, or the cache header above does not prove it
fixed. Use a maintained, qualified PBX package before claiming that gate passed.

Then use current verified owned destinations for HUMAN consent off, accepted,
denied and timeout, and MACHINE voicemail off and on. Each requires one terminal
record, no duplicate effect, and no stuck channel. Source tests do not replace
caller-heard acceptance or promote LKG.
