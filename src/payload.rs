//! Message bodies, in the MQTT Status plugin's format for Trunk Recorder, so
//! existing consumers read them unchanged. Fields the recorder doesn't report
//! keep their place with an empty or zero value.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use serde_json::{json, Value};
use trunk_recorder_plugin::{CallInfo, ConcludedCall, NotRecorded, Status, SystemKind, UnitEvent, UnitWhat};

#[derive(Clone, Default)]
struct Talkgroup {
    alpha_tag: String,
    description: String,
    group: String,
    tag: String,
}

/// A system's identity, as far as its control channel has stated it.
#[derive(Clone, Copy, Default, PartialEq)]
struct Identity {
    nac: Option<u32>,
    wacn: Option<u32>,
    sys_id: Option<u32>,
    rfss: Option<u32>,
    site: Option<u32>,
}

/// The systems, and the talkgroup and radio names seen so far.
#[derive(Default)]
pub struct Directory {
    /// (index, short name, kind); a system's `sys_num` is its position.
    systems: Vec<(u16, String, SystemKind)>,
    identity: HashMap<u16, Identity>,
    talkgroups: HashMap<(u16, u32), Talkgroup>,
    units: HashMap<(u16, u32), String>,
    /// Short names of the systems left out: nothing of theirs is published.
    left_out: HashSet<String>,
    /// Each system's id (by index): the same across runs and renames (0: a recorder before v0.4.0).
    ids: HashMap<u16, u32>,
}

impl Directory {
    /// `systems`: (index, short name, kind), in the recorder's order.
    pub fn new(systems: impl IntoIterator<Item = (u16, String, SystemKind)>) -> Directory {
        Directory { systems: systems.into_iter().collect(), ..Default::default() }
    }

    /// Leave out the systems named in `names` (short names); the names no system has.
    /// They keep their `sys_num`, so the others' don't move when the list changes.
    pub fn disable_systems(&mut self, names: &[String]) -> Vec<String> {
        let names: Vec<&str> = names.iter().map(|n| n.trim()).filter(|n| !n.is_empty()).collect();
        self.left_out = names.iter().filter(|n| self.systems.iter().any(|s| s.1 == **n)).map(|n| n.to_string()).collect();
        names.into_iter().filter(|n| !self.left_out.contains(*n)).map(String::from).collect()
    }

    /// Whether the system named `short_name` is published (not left out).
    pub fn published(&self, short_name: &str) -> bool {
        !self.left_out.contains(short_name)
    }

    /// Whether system `index` is conventional (by its kind: recorders since
    /// v0.1.16 number every system from 0, conventional ones too).
    pub fn conventional(&self, index: u16) -> bool {
        self.systems.iter().any(|s| s.0 == index && s.2 == SystemKind::Conventional)
    }

    /// Give each system (by index) its id, from `hello`.
    pub fn set_ids(&mut self, ids: impl IntoIterator<Item = (u16, u32)>) {
        self.ids = ids.into_iter().collect();
    }

    /// System `index`'s id: the same across runs and renames, unlike `sys_num` (none from an older recorder).
    pub fn sys_id(&self, index: u16) -> Option<u32> {
        self.ids.get(&index).copied().filter(|&id| id > 0)
    }

    /// `v` with system `index`'s `sys_id` last (after Trunk Recorder's fields), when the recorder gives one.
    pub fn with_id(&self, index: u16, mut v: Value) -> Value {
        if let (Some(id), Some(o)) = (self.sys_id(index), v.as_object_mut()) {
            o.insert("sys_id".into(), id.into());
        }
        v
    }

    pub fn sys_num(&self, index: u16) -> usize {
        self.systems.iter().position(|s| s.0 == index).unwrap_or(index as usize)
    }

    /// Learn each system's identity from a status; the systems whose identity changed.
    /// What's known is kept: a value the status leaves out isn't forgotten. A system
    /// of several sites has an entry for each: its first site's is the system's.
    pub fn learn_identity(&mut self, s: &Status) -> Vec<u16> {
        let mut changed = Vec::new();
        let mut seen = HashSet::new();
        for y in s.systems.iter().filter(|y| seen.insert(y.scope.index)) {
            let id = self.identity.entry(y.scope.index).or_default();
            let new = Identity {
                nac: y.scope.identity.nac.map(u32::from).or(id.nac),
                wacn: y.scope.identity.wacn.or(id.wacn),
                sys_id: y.scope.identity.sys_id.or(id.sys_id),
                rfss: y.scope.identity.rfss.or(id.rfss),
                site: y.scope.identity.site.or(id.site),
            };
            if new != *id {
                *id = new;
                changed.push(y.scope.index);
            }
        }
        changed
    }

    /// Learn names from a call that started.
    pub fn learn_start(&mut self, c: &CallInfo) {
        if !c.talkgroup_tag.is_empty() {
            self.talkgroups.entry((c.system, c.talkgroup)).or_default().alpha_tag = c.talkgroup_tag.clone();
        }
    }

    /// Learn names from a recorded call.
    pub fn learn_concluded(&mut self, c: &ConcludedCall) {
        let r = &c.call;
        if !r.talkgroup_tag.is_empty() || !r.talkgroup_description.is_empty() {
            self.talkgroups.insert(
                (c.system, r.talkgroup),
                Talkgroup {
                    alpha_tag: r.talkgroup_tag.clone(),
                    description: r.talkgroup_description.clone(),
                    group: r.talkgroup_group.clone(),
                    tag: r.talkgroup_group_tag.clone(),
                },
            );
        }
        for s in &r.src_list {
            let name = if s.tag.is_empty() { &s.tag_ota } else { &s.tag };
            if !name.is_empty() && s.src > 0 {
                self.units.insert((c.system, s.src as u32), name.clone());
            }
        }
    }

    fn unit_tag(&self, system: u16, unit: u32) -> &str {
        self.units.get(&(system, unit)).map_or("", |s| s.as_str())
    }

    fn tg_fields(&self, system: u16, talkgroup: u32, patches: &[u32]) -> Value {
        let t = self.talkgroups.get(&(system, talkgroup)).cloned().unwrap_or_default();
        json!({
            "talkgroup": talkgroup,
            "talkgroup_alpha_tag": t.alpha_tag,
            "talkgroup_description": t.description,
            "talkgroup_group": t.group,
            "talkgroup_tag": t.tag,
            "talkgroup_patches": patch_string(patches),
        })
    }
}

fn patch_string(p: &[u32]) -> String {
    p.iter().map(|t| t.to_string()).collect::<Vec<_>>().join(",")
}

fn round2(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}

/// Merge `b`'s fields into `a` (both objects), keeping `a`'s order.
fn extend(mut a: Value, b: Value) -> Value {
    if let (Some(a), Value::Object(b)) = (a.as_object_mut(), b) {
        a.extend(b);
    }
    a
}

/// Trunk Recorder's state names.
fn state_type(s: i64) -> &'static str {
    match s {
        0 => "MONITORING",
        1 => "RECORDING",
        2 => "INACTIVE",
        3 => "ACTIVE",
        4 => "IDLE",
        6 => "STOPPED",
        7 => "AVAILABLE",
        8 => "IGNORE",
        -1 => "COMPLETED",
        _ => "",
    }
}

/// Trunk Recorder's monitoring state for why a call isn't recorded.
fn mon_state(reason: Option<NotRecorded>) -> (i64, &'static str) {
    match reason {
        Some(NotRecorded::UnknownTg) => (1, "UNKNOWN_TG"),
        // Left out by the system's talkgroup choice, as Trunk Recorder's ignored talkgroups are.
        Some(NotRecorded::Ignored | NotRecorded::NotPicked) => (2, "IGNORED_TG"),
        Some(NotRecorded::NoSource) => (3, "NO_SOURCE"),
        Some(NotRecorded::NoRecorder) => (4, "NO_RECORDER"),
        Some(NotRecorded::Encrypted) => (5, "ENCRYPTED"),
        // Trunk Recorder has no state for these.
        Some(NotRecorded::NoFrequency | NotRecorded::NoDecoder | NotRecorded::DecoderFailed) | None => (0, "UNSPECIFIED"),
    }
}

/// A call in progress (`call_start`, `calls_active`).
pub fn active_call(d: &Directory, c: &CallInfo, now: f64) -> Value {
    let start = c.start_time.floor() as i64;
    let unit = c.units.first().copied().unwrap_or(0);
    let state = if c.recording { 1 } else { 0 };
    let (mon, mon_type) = mon_state(c.reason);
    let audio_type = if c.analog {
        "analog"
    } else if c.tdma_slot.is_some() {
        "digital tdma"
    } else {
        "digital"
    };
    let head = json!({
        "id": format!("{}_{}_{}", d.sys_num(c.system), c.talkgroup, start),
        "call_num": c.id,
        "sys_num": d.sys_num(c.system),
        "sys_name": c.short_name,
        "freq": c.freq_hz as f64,
        "unit": unit,
        "unit_alpha_tag": d.unit_tag(c.system, unit),
    });
    let tail = json!({
        "elapsed": (now - c.start_time).max(0.0).round() as i64,
        "length": round2((now - c.start_time).max(0.0)),
        "call_state": state,
        "call_state_type": state_type(state),
        "mon_state": mon,
        "mon_state_type": mon_type,
        "audio_type": audio_type,
        "phase2_tdma": c.tdma_slot.is_some(),
        "tdma_slot": c.tdma_slot.unwrap_or(0),
        "analog": c.analog,
        "rec_num": -1,
        "src_num": -1,
        "rec_state": -1,
        "rec_state_type": "",
        "conventional": d.conventional(c.system),
        "encrypted": c.encrypted,
        "emergency": c.emergency,
        "start_time": start,
        "stop_time": 0,
    });
    let mut v = extend(extend(head, d.tg_fields(c.system, c.talkgroup, &c.patched_talkgroups)), tail);
    cipher(&mut v, c.algid.map(i64::from), c.key_id.map(i64::from), c.decrypted);
    d.with_id(c.system, v)
}

/// The cipher an encrypted call's voice named, once heard, and whether it was decrypted.
fn cipher(v: &mut Value, algid: Option<i64>, key_id: Option<i64>, decrypted: bool) {
    if let (Some(a), Some(k)) = (algid, key_id) {
        v["algid"] = json!(a);
        v["key_id"] = json!(k);
    }
    v["decrypted"] = json!(decrypted);
}

/// A call that ended without being recorded (`call_ignored`), and why.
pub fn ignored_call(d: &Directory, c: &CallInfo, now: f64) -> Value {
    let mut v = active_call(d, c, now);
    v["call_state"] = json!(-1);
    v["call_state_type"] = json!(state_type(-1));
    v["stop_time"] = json!(now.floor() as i64);
    v["reason"] = json!(c.reason.map_or("unspecified", NotRecorded::key));
    v
}

/// The unit that started a call (`unit_topic/<short name>/call`); None without one.
pub fn unit_call(d: &Directory, c: &CallInfo) -> Option<Value> {
    let unit = *c.units.first()?;
    let head = json!({ "sys_num": d.sys_num(c.system), "sys_name": c.short_name, "unit": unit, "unit_alpha_tag": d.unit_tag(c.system, unit) });
    let tail = json!({ "call_num": c.id, "freq": c.freq_hz as f64, "encrypted": c.encrypted, "start_time": c.start_time.floor() as i64 });
    Some(d.with_id(c.system, extend(extend(head, d.tg_fields(c.system, c.talkgroup, &c.patched_talkgroups)), tail)))
}

/// The audio file `call_filename` names: the M4A when `m4a`, else the WAV.
fn file_name(p: &Path) -> String {
    p.display().to_string()
}

/// A recorded call (`call_end`).
pub fn call_end(d: &Directory, c: &ConcludedCall, prefer_m4a: bool, now: i64) -> Value {
    let r = &c.call;
    let first = r.src_list.first();
    let unit = first.map_or(0, |s| s.src);
    let unit_tag = first.map_or(String::new(), |s| if s.tag.is_empty() { s.tag_ota.clone() } else { s.tag.clone() });
    let sys_num = d.sys_num(c.system);
    let file = match (&c.files.m4a, prefer_m4a) {
        (Some(m4a), true) => file_name(m4a),
        _ => file_name(&c.files.wav),
    };
    let mut v = json!({
        "id": format!("{sys_num}_{}_{}", r.talkgroup, r.start_time),
        "call_num": r.call_num,
        "sys_num": sys_num,
        "sys_name": r.short_name,
        "freq": r.freq as f64,
        "unit": unit,
        "unit_alpha_tag": unit_tag,
        "talkgroup": r.talkgroup,
        "talkgroup_alpha_tag": r.talkgroup_tag,
        "talkgroup_description": r.talkgroup_description,
        "talkgroup_group": r.talkgroup_group,
        "talkgroup_tag": r.talkgroup_group_tag,
        "talkgroup_patches": patch_string(&r.patched_talkgroups),
        "elapsed": r.stop_time - r.start_time,
        "length": round2(r.call_length),
        "call_state": -1,
        "call_state_type": "COMPLETED",
        "mon_state": 0,
        "mon_state_type": "UNSPECIFIED",
        "audio_type": r.audio_type,
        "phase2_tdma": r.phase2_tdma,
        "tdma_slot": r.tdma_slot,
        "analog": r.audio_type == "analog",
        "rec_num": r.recorder_num,
        "src_num": r.source_num,
        "rec_state": 6,
        "rec_state_type": "STOPPED",
        "conventional": d.conventional(c.system),
        "encrypted": r.encrypted,
        "emergency": r.emergency,
        "start_time": r.start_time,
        "stop_time": r.stop_time,
        "process_call_time": now,
        "error_count": r.error_count(),
        "spike_count": r.spike_count(),
        "retry_attempt": 0,
        "freq_error": r.freq_error,
        "signal": round2(r.signal.unwrap_or(0.0)),
        "noise": round2(r.noise.unwrap_or(0.0)),
        "call_filename": file,
    });
    // Trunk Recorder Pro's own measurements, when it made them (not in Trunk Recorder's message).
    for (k, x) in [("snr", r.snr), ("clean_voice_pct", r.clean_voice_pct)] {
        if let Some(x) = x {
            v[k] = json!(round2(x));
        }
    }
    // The call JSON writes -1 for no cipher heard.
    let id = |x: i64| Some(x).filter(|x| *x >= 0);
    cipher(&mut v, id(r.algid), id(r.key_id), r.decrypted);
    d.with_id(c.system, v)
}

/// Each transmission of a recorded call (`unit_topic/<short name>/end`).
pub fn unit_ends(d: &Directory, c: &ConcludedCall) -> Vec<Value> {
    let r = &c.call;
    // Decoder errors by stretch of audio, to share out between transmissions.
    let errors: Vec<(f64, u64)> = r.error_list.iter().map(|e| (e.pos, e.error_count)).collect();
    let n = r.src_list.len();
    (0..n)
        .map(|i| {
            let s = &r.src_list[i];
            let end = if i + 1 < n { r.src_list[i + 1].pos } else { r.call_length };
            let length = (end - s.pos).max(0.0);
            let error_count: u64 = errors.iter().filter(|(p, _)| *p >= s.pos && (*p < end || i + 1 == n)).map(|(_, e)| e).sum();
            let stop = s.time + length.round() as i64;
            let mut head = json!({
                "sys_num": d.sys_num(c.system),
                "sys_name": r.short_name,
                "unit": s.src,
                "unit_alpha_tag": if s.tag.is_empty() { &s.tag_ota } else { &s.tag },
                "talkgroup": r.talkgroup,
                "talkgroup_alpha_tag": r.talkgroup_tag,
                "talkgroup_description": r.talkgroup_description,
                "talkgroup_group": r.talkgroup_group,
                "talkgroup_tag": r.talkgroup_group_tag,
                "talkgroup_patches": patch_string(&r.patched_talkgroups),
                "call_num": r.call_num,
                "freq": r.freq as f64,
                "position": round2(s.pos),
                "length": round2(length),
                "emergency": s.emergency,
                "encrypted": r.encrypted,
                "start_time": s.time,
                "stop_time": stop,
                "error_count": error_count,
                "spike_count": 0,
                "sample_count": (length * 8000.0).round() as u64,
                "transmission_filename": file_name(&c.files.wav),
            });
            // Where the radio said it was (GPS), when it did.
            if let (Some(lat), Some(lon)) = (s.lat, s.lon) {
                head["lat"] = json!(lat);
                head["lon"] = json!(lon);
            }
            d.with_id(c.system, head)
        })
        .collect()
}

/// A unit event: its subtopic and body; None for kinds this plugin doesn't send.
pub fn unit_event(d: &Directory, e: &UnitEvent) -> Option<(&'static str, Value)> {
    let sub = match e.what {
        UnitWhat::Registration => "on",
        UnitWhat::Deregistration => "off",
        UnitWhat::Acknowledge => "ackresp",
        UnitWhat::Affiliation => "join",
        UnitWhat::DataGrant => "data",
        UnitWhat::AnswerRequest => "ans_req",
        UnitWhat::Location => "location",
        UnitWhat::CallAlert => "call_alert",
        UnitWhat::EmergencyAlarm => "emergency",
        UnitWhat::PrivateCall | UnitWhat::Position { .. } | UnitWhat::Alias { .. } | UnitWhat::Other => return None,
    };
    let head = json!({ "sys_num": d.sys_num(e.system), "sys_name": e.short_name, "unit": e.unit, "unit_alpha_tag": d.unit_tag(e.system, e.unit) });
    let body = match (sub, e.talkgroup) {
        ("call_alert", target) => {
            let target = target.unwrap_or(0);
            extend(head, json!({ "target_unit": target, "target_unit_alpha_tag": d.unit_tag(e.system, target) }))
        }
        (_, Some(tg)) => extend(head, d.tg_fields(e.system, tg, &[])),
        (_, None) => head,
    };
    Some((sub, d.with_id(e.system, body)))
}

/// Control channel decode rates (`rates`); conventional channels have none.
pub fn rates(d: &Directory, s: &Status, interval: f64) -> Value {
    Value::Array(
        s.systems
            .iter()
            .filter(|y| !d.conventional(y.scope.index) && d.published(&y.scope.short_name))
            .map(|y| {
                let mut v = d.with_id(
                    y.scope.index,
                    json!({
                        "sys_num": d.sys_num(y.scope.index),
                        "sys_name": y.scope.short_name,
                        "decoderate": round2(y.decode_rate),
                        "decoderate_interval": round2(interval),
                        "control_channel": y.scope.control_channel_hz.unwrap_or(0) as f64,
                    }),
                );
                // A system of several sites has a rate for each: which this is.
                if !y.scope.site_name.is_empty() && y.scope.site_name != y.scope.short_name {
                    v["site_name"] = json!(y.scope.site_name);
                }
                v
            })
            .collect(),
    )
}

/// The systems (`systems`, retained).
pub fn systems(d: &Directory) -> Value {
    Value::Array((0..d.systems.len()).filter(|&i| d.published(&d.systems[i].1)).map(|i| system_at(d, i)).collect())
}

/// One system (`system`), as in `systems`; None for one the recorder didn't name at the start, or one left out.
pub fn system(d: &Directory, index: u16) -> Option<Value> {
    let i = d.systems.iter().position(|s| s.0 == index)?;
    d.published(&d.systems[i].1).then(|| system_at(d, i))
}

/// The system at `sys_num` `i`, with its identity as Trunk Recorder writes it:
/// hex for the IDs, and 0 for what isn't known yet.
fn system_at(d: &Directory, i: usize) -> Value {
    let (index, name, kind) = &d.systems[i];
    let id = d.identity.get(index).copied().unwrap_or_default();
    let hex = |v: Option<u32>| format!("{:X}", v.unwrap_or(0));
    d.with_id(
        *index,
        json!({
            "sys_num": i,
            "sys_name": name,
            "type": kind,
            "sysid": hex(id.sys_id),
            "wacn": hex(id.wacn),
            "nac": hex(id.nac),
            "rfss": id.rfss.unwrap_or(0),
            "site_id": id.site.unwrap_or(0),
        }),
    )
}

/// What the recorder is set up with (`config`, retained).
pub fn config(d: &Directory, capture_dir: &Path, instance_id: &str) -> Value {
    let systems: Vec<Value> = d
        .systems
        .iter()
        .enumerate()
        .filter(|(_, s)| d.published(&s.1))
        .map(|(i, (index, name, kind))| d.with_id(*index, json!({ "sys_num": i, "sys_name": name, "system_type": kind })))
        .collect();
    json!({ "systems": systems, "capture_dir": capture_dir.display().to_string(), "instance_id": instance_id })
}

#[cfg(test)]
mod tests {
    use super::*;
    use trunk_recorder_plugin::{CallRecord, ErrorInterval, SiteIdentity, SiteScope, SrcEntry, SystemStatus};

    fn dir() -> Directory {
        Directory {
            systems: vec![(0, "east".into(), SystemKind::P25), (1, "west".into(), SystemKind::P25), (2, "conv".into(), SystemKind::Conventional)],
            ..Default::default()
        }
    }

    #[test]
    fn active_call_matches_trunk_recorder() {
        let d = dir();
        let c = CallInfo {
            id: 42,
            system: 2,
            short_name: "conv".into(),
            talkgroup: 101,
            freq_hz: 154_430_000,
            analog: true,
            recording: false,
            reason: Some(NotRecorded::Encrypted),
            start_time: 1_700_000_000.4,
            units: vec![7],
            ..Default::default()
        };
        let v = active_call(&d, &c, 1_700_000_003.0);
        assert_eq!(v["id"], "2_101_1700000000");
        assert_eq!(v["sys_num"], 2);
        assert_eq!((v["mon_state"].as_i64(), v["mon_state_type"].as_str()), (Some(5), Some("ENCRYPTED")));
        assert_eq!(v["call_state_type"], "MONITORING");
        assert_eq!(v["audio_type"], "analog");
        assert_eq!(v["elapsed"], 3);
        assert_eq!(v["conventional"], true);
        let keys: Vec<&str> = v.as_object().unwrap().keys().map(|k| k.as_str()).collect();
        assert_eq!(&keys[..9], ["id", "call_num", "sys_num", "sys_name", "freq", "unit", "unit_alpha_tag", "talkgroup", "talkgroup_alpha_tag"]);
    }

    #[test]
    fn transmissions_share_out_errors() {
        let d = dir();
        let mut call = CallRecord { short_name: "west".into(), talkgroup: 9, call_length: 10.0, start_time: 100, stop_time: 110, ..Default::default() };
        call.src_list = vec![
            SrcEntry { src: 1, time: 100, pos: 0.0, tag_ota: "ENG 1".into(), ..Default::default() },
            SrcEntry { src: 2, time: 104, pos: 4.0, lat: Some(30.0529), lon: Some(-83.17565), ..Default::default() },
        ];
        call.error_list = [(0.0, 3), (5.0, 4), (9.5, 1)].map(|(pos, error_count)| ErrorInterval { pos, error_count, ..Default::default() }).to_vec();
        call.snr = Some(18.5);
        // (No cipher heard, and clean voice not measured: the record's defaults.)
        let c = ConcludedCall { path: "west/x".into(), system: 1, call, ..Default::default() };
        let ends = unit_ends(&d, &c);
        assert_eq!(ends.len(), 2);
        assert_eq!((ends[0]["length"].as_f64(), ends[0]["error_count"].as_u64()), (Some(4.0), Some(3)));
        assert_eq!((ends[1]["length"].as_f64(), ends[1]["error_count"].as_u64()), (Some(6.0), Some(5)));
        assert_eq!(ends[0]["unit_alpha_tag"], "ENG 1");
        assert_eq!(ends[1]["stop_time"], 110);
        assert!(ends[0].get("lat").is_none());
        assert_eq!((ends[1]["lat"].as_f64(), ends[1]["lon"].as_f64()), (Some(30.0529), Some(-83.17565)));
        let end = call_end(&d, &c, false, 200);
        assert_eq!(end["id"], "1_9_100");
        assert_eq!(end["unit_alpha_tag"], "ENG 1");
        assert_eq!((end["snr"].as_f64(), end["decrypted"].as_bool()), (Some(18.5), Some(false)));
        assert!(end.get("clean_voice_pct").is_none(), "not measured: left out");
        assert!(end.get("algid").is_none() && end.get("key_id").is_none(), "no cipher heard: left out");
        // An encrypted call with its cipher, from the call JSON as the recorder writes it.
        let call: CallRecord = serde_json::from_value(json!({ "encrypted": 1, "decrypted": 1, "algid": 0x84, "key_id": 4097 })).unwrap();
        let end = call_end(&d, &ConcludedCall { system: 1, call, ..Default::default() }, false, 200);
        assert_eq!((end["algid"].as_i64(), end["key_id"].as_i64(), end["decrypted"].as_bool()), (Some(0x84), Some(4097), Some(true)));
    }

    #[test]
    fn calls_not_recorded_say_why() {
        let d = dir();
        let c = CallInfo {
            id: 9,
            system: 0,
            short_name: "east".into(),
            talkgroup: 5,
            encrypted: true,
            algid: Some(0xAA),
            key_id: Some(0x1B50),
            recording: false,
            reason: Some(NotRecorded::Encrypted),
            start_time: 100.0,
            ..Default::default()
        };
        let v = ignored_call(&d, &c, 108.5);
        assert_eq!(
            (v["reason"].as_str(), v["mon_state_type"].as_str(), v["call_state_type"].as_str()),
            (Some("encrypted"), Some("ENCRYPTED"), Some("COMPLETED"))
        );
        assert_eq!((v["stop_time"].as_i64(), v["length"].as_f64()), (Some(108), Some(8.5)));
        assert_eq!((v["algid"].as_i64(), v["key_id"].as_i64(), v["decrypted"].as_bool()), (Some(0xAA), Some(0x1B50), Some(false)));
        let c = CallInfo { reason: Some(NotRecorded::Ignored), encrypted: false, algid: None, key_id: None, ..c };
        let v = ignored_call(&d, &c, 101.0);
        assert_eq!((v["reason"].as_str(), v["mon_state_type"].as_str()), (Some("ignored"), Some("IGNORED_TG")));
        assert!(v.get("algid").is_none());
    }

    #[test]
    fn unit_events_use_learned_names() {
        let mut d = dir();
        let mut call = CallRecord { talkgroup: 5, talkgroup_tag: "Fire Disp".into(), talkgroup_group_tag: "Fire Dispatch".into(), ..Default::default() };
        call.src_list = vec![SrcEntry { src: 77, tag: "Medic 7".into(), ..Default::default() }];
        d.learn_concluded(&ConcludedCall { system: 0, call, ..Default::default() });
        let e = UnitEvent { system: 0, short_name: "east".into(), what: UnitWhat::Affiliation, unit: 77, talkgroup: Some(5), time: 0.0, ..Default::default() };
        let (sub, v) = unit_event(&d, &e).unwrap();
        assert_eq!(sub, "join");
        assert_eq!(v["unit_alpha_tag"], "Medic 7");
        assert_eq!((v["talkgroup_alpha_tag"].as_str(), v["talkgroup_tag"].as_str()), (Some("Fire Disp"), Some("Fire Dispatch")));
        let e = UnitEvent { what: UnitWhat::CallAlert, unit: 3, talkgroup: Some(77), ..e };
        let (sub, v) = unit_event(&d, &e).unwrap();
        assert_eq!((sub, v["target_unit"].as_u64(), v["target_unit_alpha_tag"].as_str()), ("call_alert", Some(77), Some("Medic 7")));
        let e = UnitEvent { what: UnitWhat::EmergencyAlarm, unit: 77, talkgroup: Some(5), ..e };
        let (sub, v) = unit_event(&d, &e).unwrap();
        assert_eq!((sub, v["unit_alpha_tag"].as_str(), v["talkgroup_alpha_tag"].as_str()), ("emergency", Some("Medic 7"), Some("Fire Disp")));
        for what in [UnitWhat::PrivateCall, UnitWhat::Position { lat: 1.0, lon: 2.0 }, UnitWhat::Alias { text: "E1".into() }, UnitWhat::Other] {
            assert!(unit_event(&d, &UnitEvent { what, ..Default::default() }).is_none());
        }
    }

    #[test]
    fn rates_skip_conventional() {
        let d = dir();
        let s = Status {
            time: 0.0,
            systems: vec![
                SystemStatus {
                    scope: SiteScope { index: 1, short_name: "west".into(), control_channel_hz: Some(851_012_500), ..Default::default() },
                    decode_rate: 38.456,
                    ..Default::default()
                },
                SystemStatus { scope: SiteScope { index: 2, short_name: "conv".into(), ..Default::default() }, ..Default::default() },
            ],
            ..Default::default()
        };
        let v = rates(&d, &s, 5.0);
        assert_eq!(v.as_array().unwrap().len(), 1);
        assert_eq!((v[0]["sys_num"].as_u64(), v[0]["decoderate"].as_f64()), (Some(1), Some(38.46)));
    }

    #[test]
    fn systems_take_their_identity_as_it_is_stated() {
        let mut d = dir();
        let status = |y: SystemStatus| Status { time: 0.0, systems: vec![y], ..Default::default() };
        let west = SystemStatus { scope: SiteScope { index: 1, short_name: "west".into(), ..Default::default() }, ..Default::default() };
        // Nothing stated yet: zeros, as Trunk Recorder sends them, and nothing changed.
        assert!(d.learn_identity(&status(west.clone())).is_empty());
        let v = systems(&d);
        assert_eq!((v[1]["sysid"].as_str(), v[1]["wacn"].as_str(), v[1]["nac"].as_str(), v[1]["rfss"].as_u64()), (Some("0"), Some("0"), Some("0"), Some(0)));
        // The control channel names the system, then the site.
        let named = SystemStatus {
            scope: SiteScope {
                identity: SiteIdentity { nac: Some(0xBCC), wacn: Some(0xBBBBB), sys_id: Some(0x555), ..Default::default() },
                ..west.scope.clone()
            },
            ..west.clone()
        };
        assert_eq!(d.learn_identity(&status(named)), [1]);
        let sited = SystemStatus {
            scope: SiteScope { identity: SiteIdentity { rfss: Some(1), site: Some(7), ..Default::default() }, ..west.scope.clone() },
            ..west.clone()
        };
        assert_eq!(d.learn_identity(&status(sited)), [1]);
        let v = system(&d, 1).unwrap();
        assert_eq!(v, json!({ "sys_num": 1, "sys_name": "west", "type": "p25", "sysid": "555", "wacn": "BBBBB", "nac": "BCC", "rfss": 1, "site_id": 7 }));
        assert_eq!(systems(&d)[1], v);
        // The same again, or a status that leaves it out: no change, and nothing forgotten.
        assert!(d.learn_identity(&status(west)).is_empty());
        assert_eq!(system(&d, 1).unwrap()["site_id"], 7);
        assert!(system(&d, 9).is_none());
    }

    #[test]
    fn a_system_of_several_sites_is_its_first_sites() {
        let mut d = dir();
        d.set_ids([(0, 0), (1, 4)]);
        let site = |name: &str, site: u32, rate: f64| SystemStatus {
            scope: SiteScope {
                index: 1,
                short_name: "west".into(),
                site_name: name.into(),
                identity: SiteIdentity { sys_id: Some(0x555), site: Some(site), ..Default::default() },
                ..Default::default()
            },
            decode_rate: rate,
            ..Default::default()
        };
        let s = Status { time: 0.0, systems: vec![site("west-a", 1, 40.0), site("west-b", 2, 20.0)], ..Default::default() };
        // Its identity is its first site's, and stays put from one status to the next.
        assert_eq!(d.learn_identity(&s), [1]);
        assert!(d.learn_identity(&s).is_empty());
        let v = system(&d, 1).unwrap();
        assert_eq!((v["site_id"].as_u64(), v["sys_id"].as_u64()), (Some(1), Some(4)));
        // A rate for each site, named; the system's id last, after Trunk Recorder's fields.
        let r = rates(&d, &s, 5.0);
        assert_eq!(r.as_array().unwrap().iter().map(|x| x["site_name"].as_str().unwrap()).collect::<Vec<_>>(), ["west-a", "west-b"]);
        assert_eq!(r[0].as_object().unwrap().keys().next_back().map(String::as_str), Some("site_name"));
        assert_eq!(r[0]["sys_id"], 4);
        // No id from an older recorder: no sys_id.
        assert!(systems(&d)[0].get("sys_id").is_none());
    }

    #[test]
    fn systems_left_out_are_in_no_list() {
        let mut d = dir();
        assert_eq!(d.disable_systems(&["east".into(), " gone ".into(), "".into()]), ["gone"]);
        assert!(!d.published("east") && d.published("west"));
        let names = |v: &Value| v.as_array().unwrap().iter().map(|s| s["sys_name"].as_str().unwrap().to_string()).collect::<Vec<_>>();
        assert_eq!(names(&systems(&d)), ["west", "conv"]);
        // The others keep their sys_num.
        assert_eq!(systems(&d)[0]["sys_num"], 1);
        assert_eq!(names(&config(&d, Path::new("/x"), "i")["systems"]), ["west", "conv"]);
        assert!(system(&d, 0).is_none() && system(&d, 1).is_some());
        let s = Status {
            time: 0.0,
            systems: vec![
                SystemStatus { scope: SiteScope { index: 0, short_name: "east".into(), ..Default::default() }, decode_rate: 40.0, ..Default::default() },
                SystemStatus { scope: SiteScope { index: 1, short_name: "west".into(), ..Default::default() }, decode_rate: 39.0, ..Default::default() },
            ],
            ..Default::default()
        };
        assert_eq!(names(&rates(&d, &s, 1.0)), ["west"]);
        // Back again once it's no longer left out.
        d.disable_systems(&[]);
        assert_eq!(names(&rates(&d, &s, 1.0)), ["east", "west"]);
    }
}
