# Changelog

## [0.2.2]

- Built with trunk-recorder-plugin 0.23.0, made for Trunk Recorder Pro v0.7.0. A call not recorded because its
  talkgroup isn't among those its system records (`notPicked`) has `mon_state` `IGNORED_TG`, as Trunk Recorder's
  ignored talkgroups; one with no decoder (`noDecoder`) or whose decoding failed (`decoderFailed`) has
  `UNSPECIFIED`. `call_ignored`'s `reason` sends them as the recorder spells them. The published decode rate is the
  recorder's new one: messages a second on the air, and 0 once the radio has sent nothing for 10 s.

## [0.2.1]

- Built with trunk-recorder-plugin 0.20.0, so it keeps working when a later recorder adds a kind of system,
  a reason or a mode it doesn't know. Needs Trunk Recorder Pro newer than v0.5.3. Everything published is unchanged.

## [0.2.0]

- **Changed: `call_ignored`'s `reason` is spelled as the recorder spells it now**, in camelCase:
  `unknownTg`, `noSource` and `noRecorder` where 0.1.9 sent `unknown_tg`, `no_source` and
  `no_recorder` (`encrypted` and `ignored` are unchanged). A consumer that matches on these
  values needs the new spellings; `mon_state` and `mon_state_type` are as before.
- Built with trunk-recorder-plugin 0.19.0: needs Trunk Recorder Pro newer than v0.5.3. Unit
  events, system kinds and why a call wasn't recorded are read as the SDK's types; the unit
  kinds the recorder now tells that Trunk Recorder's plugin has no message for (`private_call`,
  `position`, `alias`) aren't published, as before. Everything else published is unchanged.

## [0.1.9]

- Built with trunk-recorder-plugin 0.14.0, for Trunk Recorder Pro v0.4.0. `systems` and
  `system` have the system ID, WACN, NAC, RFSS and site again: with 0.1.8 on recent recorders
  they read as 0.
- `sys_id` in every message with `sys_num`: the system's id, the same across restarts and
  renames (from v0.4.0; left out with an older recorder).
- A system of several sites: a rate for each in `rates`, with its `site_name`; its identity in
  `systems` is its first site's, rather than each site's in turn.

## [0.1.8]

- Disable system reports, unit reports and audio reports, each a list of systems to tick: a
  disabled system publishes nothing (no calls, unit activity or audio, and no place in
  `calls_active`, `rates`, `systems`, `system` or `config`), or nothing to the unit topic, or
  its calls without audio. Other systems keep their `sys_num`. A disabled system's recorded
  calls are reported as skipped, and its Home Assistant entities are taken out.
- The settings are marked the same for every system (`x-global`): a Trunk Recorder Pro that
  knows the mark no longer shows them to override on each system's card, which the plugin
  never read.

## [0.1.7]

- Built with trunk-recorder-plugin 0.5.0 from crates.io, for Trunk Recorder Pro v0.2.0. A
  conventional system is told by its kind (systems are numbered from 0 there, conventional ones
  too). `freq_error`, `signal`, `noise`, `snr`, `clean_voice_pct`, `rec_num`, `src_num`, the cipher
  and each transmission's errors are read from the call record's named fields: on v0.2.0 they
  are no longer in its extra fields, where they would have read as 0 or -1.

## [0.1.6]

- `systems` carries each system's ID, WACN, NAC, RFSS and site once its control channel has
  stated them, and is sent again whenever they change; `system` is sent for the system that
  changed. Needs Trunk Recorder Pro v0.1.12 or newer.

## [0.1.5]

- Home Assistant discovery (off by default): the recorder's status, active calls, last call,
  and each system's decode rate, control channel and calls appear in Home Assistant on their own.
- QoS and MQTT version are chosen from a menu

## [0.1.4]

- Builds against the plugin SDK of Trunk Recorder Pro v0.1.11
- `call_ignored`: calls that weren't recorded, with the reason
- Emergency alarms on `unitTopic/<shortname>/emergency`
- `snr` and `clean_voice_pct` in `call_end`; `lat` and `lon` in unit `end`
- `decrypted` and the cipher (`algid`, `key_id`) in call messages
- The broker's state, the queue and what's been sent, on Trunk Recorder Pro's dashboard
- Each recorded call is reported done to the recorder, which no longer holds its files
  waiting on this plugin
- Calls on talkgroups marked Ignore get `mon_state` `IGNORED_TG`
- `example_messages.md` with the messages and fields only Trunk Recorder Pro has

## [0.1.0]

First release. Publishes Trunk Recorder Pro's calls, unit activity and system
status to an MQTT broker, in the format of Trunk Recorder's MQTT Status
plugin.
