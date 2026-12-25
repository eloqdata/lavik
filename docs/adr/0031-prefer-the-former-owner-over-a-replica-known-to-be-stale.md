<!--
Copyright (C) 2026 EloqData Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Prefer the former owner over a replica known to be stale

## Status

Proposed.

ADR 0017 admits a restarted member to automatic candidacy when it validates a
Clean Shutdown Proof. The proof establishes that the member's population is
complete at its own frontier. It says nothing about what the owner acknowledged
after the member left. When the owner is then lost, a replica that was away can
be the only eligible candidate, and the Group continues from its old data while
the owner, back with the newer data but without a proof, is rebuilt from it.

While an owner serves, the Meta leader therefore records per Group which
members did not follow it for at least one second. A recovered candidate on
that record is *known stale*. Automatic failover uses a known stale candidate
last:

1. Any candidate that is not known stale is selected as before, without delay.
   A candidate that is behind a known stale one in the same source history lacks
   even more and does not count.
2. If every candidate is known stale and the former owner is back with a
   readable population, Meta selects the former owner through the recovery
   action of ADR 0018, with unknown loss.
3. If the former owner is not back, Meta waits for it for
   `--former-owner-wait-ms` (60 seconds by default) and then selects the best
   known stale candidate. A former owner whose preparation fails ends the wait,
   and so does an operator who promotes one of these candidates.

This is the one case in which the recovery action is not an operator's choice.
A crash of the former owner loses at most the writes that were not durable,
while the stale candidate lacks everything since it left; the committed
evidence decides between these two and not the size of the local data. Every
Group that obtained an owner without this rule still obtains one, at most the
wait later. A wait of zero ends the preference for the former owner; a known
stale candidate still goes behind the others.

The record must survive a change of the Meta leader and a restart of all
members, because a whole-site outage is where it matters most. It is the phase
of one ordinary long-running operation per Group, `replica-absence-v1`, and so
needs no new command tag, snapshot version, or field: members of an older
version store and replay it, and ignore it when they lead. It is written only
when a member starts or stops being away, never per write or heartbeat. A
leader change, a clock change, or a lost proposal can only delay an entry; the
entry of a member that follows again has no effect, since only a candidate
recovered from local data is compared with it.

## Alternatives

- Refusing a known stale candidate until an operator decides keeps the data in
  every case, but leaves without an owner a Group that recovers by itself now.
- Remembering the absence in the leader's memory loses it in exactly the
  outages that restart Meta too.
- Waiting for the former owner before every recovered candidate needs no
  record, but delays every restart of a complete Group.
- A Group policy would be replicated and versioned, but an older member rejects
  an unknown policy family and would diverge from newer ones.
