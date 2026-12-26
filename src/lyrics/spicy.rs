//! Spicy Lyrics Official API JSON parser.

use serde_json::Value;

use super::{
    Line, Lyrics, LyricsKind, LyricsSource, RawSyllable, build_line_from_syllables, secs_to_ms,
};

/// Parses a Spicy Lyrics API response (`{ "Body": { ... } }`) or a bare body
/// object carrying `"Type"` and `"Content"`.
pub fn from_spicy_json(value: &Value) -> Option<Lyrics> {
    let body = value
        .get("Body")
        .filter(|v| v.is_object())
        .unwrap_or(value);
    let kind = match body.get("Type").and_then(Value::as_str)? {
        "Syllable" => LyricsKind::Syllable,
        "Line" => LyricsKind::Line,
        "Static" => LyricsKind::Plain,
        _ => return None,
    };

    let content = body.get("Content").and_then(Value::as_array)?;
    let mut lines = Vec::new();

    for item in content {
        if item.get("Type").and_then(Value::as_str) == Some("Instrumental") {
            continue;
        }
        let opposite_aligned = item
            .get("OppositeAligned")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        match kind {
            LyricsKind::Syllable => {
                let Some(lead_val) = item.get("Lead") else {
                    continue;
                };
                let Some(lead_syls) = parse_vocal_track(lead_val) else {
                    continue;
                };
                let background: Vec<Line> = item
                    .get("Background")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(parse_vocal_track)
                            .filter_map(|syls| {
                                build_line_from_syllables(syls, opposite_aligned, None, Vec::new())
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let item_tr = item
                    .get("TransliteratedText")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                if let Some(line) =
                    build_line_from_syllables(lead_syls, opposite_aligned, item_tr, background)
                {
                    lines.push(line);
                }
            }
            LyricsKind::Line | LyricsKind::Plain => {
                let Some(text) = item
                    .get("Text")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                else {
                    continue;
                };
                let at_ms = if kind == LyricsKind::Line {
                    item.get("StartTime")
                        .and_then(Value::as_f64)
                        .and_then(secs_to_ms)
                        .or(Some(0))
                } else {
                    None
                };
                let transliterated = item
                    .get("TransliteratedText")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                lines.push(Line {
                    at_ms,
                    text,
                    words: Vec::new(),
                    opposite_aligned,
                    background: Vec::new(),
                    transliterated,
                });
            }
        }
    }

    if lines.is_empty() {
        return None;
    }
    let synced = kind != LyricsKind::Plain && lines.iter().all(|l| l.at_ms.is_some());
    if synced {
        lines.sort_by_key(|l| l.at_ms);
    }

    Some(Lyrics {
        lines,
        synced,
        instrumental: false,
        source: Some(LyricsSource::SpicyLyrics),
        kind,
    })
}

fn parse_vocal_track(val: &Value) -> Option<Vec<RawSyllable>> {
    let syls_arr = val.get("Syllables")?.as_array()?;
    let mut out = Vec::with_capacity(syls_arr.len());
    for s in syls_arr {
        let text = s.get("Text").and_then(Value::as_str)?.trim().to_string();
        if text.is_empty() {
            continue;
        }
        let Some(at_ms) = s
            .get("StartTime")
            .and_then(Value::as_f64)
            .and_then(secs_to_ms)
        else {
            continue;
        };
        let Some(end_ms) = s
            .get("EndTime")
            .and_then(Value::as_f64)
            .and_then(secs_to_ms)
        else {
            continue;
        };
        let is_part_of_word = s
            .get("IsPartOfWord")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let transliterated = s
            .get("TransliteratedText")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(str::to_string);
        out.push(RawSyllable {
            text,
            transliterated,
            at_ms,
            end_ms: end_ms.max(at_ms),
            is_part_of_word,
        });
    }
    (!out.is_empty()).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_syllable_background_duet_translit_and_skips_instrumental() {
        let raw = json!({
            "Body": {
                "Type": "Syllable",
                "Content": [
                    { "Type": "Instrumental", "StartTime": 0.0, "EndTime": 10.0 },
                    {
                        "Type": "Vocal",
                        "OppositeAligned": true,
                        "Lead": {
                            "StartTime": 10.5,
                            "EndTime": 12.0,
                            "Syllables": [
                                { "Text": "Hel", "IsPartOfWord": true, "StartTime": 10.5, "EndTime": 11.0, "TransliteratedText": "hel" },
                                { "Text": "lo", "IsPartOfWord": false, "StartTime": 11.0, "EndTime": 11.4, "TransliteratedText": "lo" },
                                { "Text": "world", "IsPartOfWord": false, "StartTime": 11.5, "EndTime": 12.0, "TransliteratedText": "world" }
                            ]
                        },
                        "Background": [
                            {
                                "StartTime": 11.6,
                                "EndTime": 12.5,
                                "Syllables": [
                                    { "Text": "yeah", "IsPartOfWord": false, "StartTime": 11.6, "EndTime": 12.5 }
                                ]
                            }
                        ]
                    }
                ]
            }
        });

        let lyrics = from_spicy_json(&raw).expect("spicy syllable JSON should parse");
        assert_eq!(lyrics.source, Some(LyricsSource::SpicyLyrics));
        assert_eq!(lyrics.kind, LyricsKind::Syllable);
        assert!(lyrics.synced);
        assert_eq!(lyrics.lines.len(), 1);
        let line = &lyrics.lines[0];
        assert!(line.opposite_aligned);
        assert_eq!(line.text, "Hello world");
        assert_eq!(line.transliterated.as_deref(), Some("hello world"));
        assert_eq!(line.words.len(), 3);
        assert!(line.words[0].is_part_of_word);
        assert_eq!(line.words[0].at_ms, 10_500);
        assert_eq!(line.words[0].end_ms, Some(11_000));
        assert_eq!(line.words[1].start, 3);
        assert_eq!(line.words[2].start, 6);
        assert_eq!(line.background.len(), 1);
        assert_eq!(line.background[0].text, "yeah");
        assert_eq!(line.background[0].at_ms, Some(11_600));
    }

    #[test]
    fn parses_line_and_static_and_rejects_invalid_floats() {
        let line_json = json!({
            "Body": {
                "Type": "Line",
                "Content": [
                    { "StartTime": 5.0, "EndTime": 7.0, "Text": "Second" },
                    { "StartTime": 1.25, "EndTime": 3.0, "Text": "First", "OppositeAligned": true }
                ]
            }
        });
        let lyrics = from_spicy_json(&line_json).unwrap();
        assert_eq!(lyrics.kind, LyricsKind::Line);
        assert!(lyrics.synced);
        assert_eq!(lyrics.lines[0].text, "First");
        assert_eq!(lyrics.lines[0].at_ms, Some(1_250));
        assert!(lyrics.lines[0].opposite_aligned);

        let static_json = json!({
            "Type": "Static",
            "Content": [ { "Text": "Plain line" } ]
        });
        let plain = from_spicy_json(&static_json).unwrap();
        assert_eq!(plain.kind, LyricsKind::Plain);
        assert!(!plain.synced);
        assert_eq!(plain.lines[0].at_ms, None);

        let bad_json = json!({
            "Body": {
                "Type": "Syllable",
                "Content": [{
                    "Type": "Vocal",
                    "Lead": {
                        "Syllables": [
                            { "Text": "bad", "StartTime": -1.0, "EndTime": 2.0 }
                        ]
                    }
                }]
            }
        });
        assert!(from_spicy_json(&bad_json).is_none());
    }
}
