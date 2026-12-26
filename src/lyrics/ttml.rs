//! AMLL / Apple Music TTML lyrics parser.

use super::{
    Line, Lyrics, LyricsKind, LyricsSource, RawSyllable, build_line_from_syllables, secs_to_ms,
};

const TTM_NS: &str = "http://www.w3.org/ns/ttml#metadata";

/// Parses AMLL TTML XML lyrics into Spotifast's `Lyrics` model.
///
/// Supports syllable-level `<span>` timing, `ttm:role="x-bg"` background
/// vocals, `ttm:role="x-roman"` transliterations, `ttm:agent="v2"` opposite
/// alignment, and skips `ttm:role="x-translation"`.
pub fn parse_ttml(xml: &str) -> Option<Lyrics> {
    let trimmed = xml.trim();
    if trimmed.is_empty() {
        return None;
    }

    let doc = roxmltree::Document::parse(trimmed).ok()?;
    let mut lines = Vec::new();
    let mut has_any_syllables = false;

    for node in doc
        .descendants()
        .filter(|n| n.is_element() && n.tag_name().name() == "p")
    {
        let p_begin = node.attribute("begin").and_then(parse_time_ms);
        let opposite_aligned = attr_ttm(&node, "agent").is_some_and(|a| a == "v2");

        let mut lead_syllables: Vec<RawSyllable> = Vec::new();
        let mut background: Vec<Line> = Vec::new();
        let mut plain_text_buf = String::new();
        let mut line_translit: Option<String> = None;

        for child in node.children() {
            if child.is_text() {
                let txt = child.text().unwrap_or("");
                if !txt.trim().is_empty() {
                    plain_text_buf.push_str(txt);
                } else if !txt.is_empty()
                    && let Some(last) = lead_syllables.last_mut()
                {
                    last.is_part_of_word = false;
                }
                continue;
            }
            if !child.is_element() {
                continue;
            }
            if child.tag_name().name() == "br" {
                if let Some(last) = lead_syllables.last_mut() {
                    last.is_part_of_word = false;
                }
                continue;
            }
            if child.tag_name().name() != "span" {
                continue;
            }

            let role = attr_ttm(&child, "role").unwrap_or("");
            match role {
                "x-translation" => continue,
                "x-roman" => {
                    let roman = collect_plain_text(child, false).trim().to_string();
                    if !roman.is_empty() {
                        line_translit = Some(match line_translit {
                            Some(prev) => format!("{prev} {roman}"),
                            None => roman,
                        });
                    }
                    continue;
                }
                "x-bg" => {
                    let bg_begin = child.attribute("begin").and_then(parse_time_ms);
                    let mut bg_syls = Vec::new();
                    collect_timed_spans(child, &mut bg_syls);
                    if let Some(last) = bg_syls.last_mut() {
                        last.is_part_of_word = false;
                    }
                    if let Some(mut bg_line) =
                        build_line_from_syllables(bg_syls, opposite_aligned, None, Vec::new())
                    {
                        if let Some(begin) = bg_begin {
                            bg_line.at_ms = Some(begin);
                        }
                        background.push(bg_line);
                    }
                    continue;
                }
                _ => {}
            }

            let before_len = lead_syllables.len();
            collect_timed_spans(child, &mut lead_syllables);
            if lead_syllables.len() == before_len {
                let txt = collect_plain_text(child, true);
                if !txt.trim().is_empty() {
                    plain_text_buf.push_str(txt.trim());
                    plain_text_buf.push(' ');
                }
            }
        }

        if !lead_syllables.is_empty() {
            has_any_syllables = true;
            if let Some(last) = lead_syllables.last_mut() {
                last.is_part_of_word = false;
            }
            if let Some(mut line) = build_line_from_syllables(
                lead_syllables,
                opposite_aligned,
                line_translit,
                background,
            ) {
                if let Some(begin) = p_begin {
                    line.at_ms = Some(begin);
                }
                lines.push(line);
            }
        } else {
            let text = plain_text_buf
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            if !text.is_empty() && p_begin.is_some() {
                lines.push(Line {
                    at_ms: p_begin,
                    text,
                    words: Vec::new(),
                    opposite_aligned,
                    background,
                    transliterated: line_translit,
                });
            }
        }
    }

    if lines.is_empty() {
        return None;
    }

    let synced = lines.iter().all(|l| l.at_ms.is_some());
    if synced {
        lines.sort_by_key(|l| l.at_ms);
    }

    let kind = if has_any_syllables {
        LyricsKind::Syllable
    } else if synced {
        LyricsKind::Line
    } else {
        LyricsKind::Plain
    };

    Some(Lyrics {
        lines,
        synced,
        instrumental: false,
        source: Some(LyricsSource::Amll),
        kind,
    })
}

fn collect_timed_spans(node: roxmltree::Node<'_, '_>, out: &mut Vec<RawSyllable>) {
    let mut has_nested_timed_span = false;
    for child in node.children() {
        if child.is_element() && child.tag_name().name() == "span" {
            let role = attr_ttm(&child, "role").unwrap_or("");
            if matches!(role, "x-translation" | "x-roman" | "x-bg") {
                continue;
            }
            if child.attribute("begin").is_some() {
                has_nested_timed_span = true;
                collect_timed_spans(child, out);
            }
        } else if child.is_text() {
            let txt = child.text().unwrap_or("");
            if !txt.is_empty()
                && txt.trim().is_empty()
                && let Some(last) = out.last_mut()
            {
                last.is_part_of_word = false;
            }
        }
    }

    if has_nested_timed_span {
        return;
    }

    let role = attr_ttm(&node, "role").unwrap_or("");
    if matches!(role, "x-translation" | "x-roman") {
        return;
    }

    let Some(begin) = node.attribute("begin").and_then(parse_time_ms) else {
        return;
    };
    let end = node
        .attribute("end")
        .and_then(parse_time_ms)
        .unwrap_or(begin)
        .max(begin);

    let raw = collect_plain_text(node, true);
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return;
    }

    let trailing_space = raw.chars().last().is_some_and(char::is_whitespace);
    out.push(RawSyllable {
        text: trimmed.to_string(),
        transliterated: None,
        at_ms: begin,
        end_ms: end,
        is_part_of_word: !trailing_space,
    });
}

fn collect_plain_text(node: roxmltree::Node<'_, '_>, exclude_special_roles: bool) -> String {
    let mut buf = String::new();
    for desc in node.descendants() {
        if desc.is_text() {
            let skip = exclude_special_roles
                && desc.ancestors().any(|anc| {
                    anc.is_element()
                        && matches!(
                            attr_ttm(&anc, "role"),
                            Some("x-translation") | Some("x-roman")
                        )
                });
            if !skip && let Some(t) = desc.text() {
                buf.push_str(t);
            }
        }
    }
    buf
}

fn attr_ttm<'a>(node: &roxmltree::Node<'a, '_>, local: &str) -> Option<&'a str> {
    node.attribute((TTM_NS, local)).or_else(|| {
        let prefixed = format!("ttm:{local}");
        node.attributes()
            .find(|a| a.name() == local || a.name() == prefixed)
            .map(|a| a.value())
    })
}

fn parse_time_ms(raw: &str) -> Option<u32> {
    let secs = parse_time_secs(raw)?;
    secs_to_ms(secs)
}

fn parse_time_secs(raw: &str) -> Option<f64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if let Some(ms_str) = s.strip_suffix("ms") {
        return ms_str.trim().parse::<f64>().ok().map(|ms| ms / 1000.0);
    }
    if let Some(sec_str) = s.strip_suffix('s') {
        return sec_str.trim().parse::<f64>().ok();
    }

    let parts: Vec<&str> = s.split(':').collect();
    match parts.len() {
        1 => parts[0].parse::<f64>().ok(),
        2 => {
            let min = parts[0].parse::<f64>().ok()?;
            let sec = parts[1].parse::<f64>().ok()?;
            Some(min * 60.0 + sec)
        }
        3 => {
            let hrs = parts[0].parse::<f64>().ok()?;
            let min = parts[1].parse::<f64>().ok()?;
            let sec = parts[2].parse::<f64>().ok()?;
            Some(hrs * 3600.0 + min * 60.0 + sec)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_syllables_word_boundaries_duet_bg_and_skips_translation() {
        let xml = r#"
        <tt xmlns="http://www.w3.org/ns/ttml" xmlns:ttm="http://www.w3.org/ns/ttml#metadata">
          <body>
            <div>
              <p begin="00:10.000" end="00:13.500" ttm:agent="v2">
                <span begin="00:10.000" end="00:10.300">Hel</span><span begin="00:10.300" end="00:10.700">lo</span>
                <span begin="00:10.800" end="00:11.400">world</span>
                <span ttm:role="x-translation">Hola mundo</span>
                <span ttm:role="x-roman">Hello world</span>
                <span ttm:role="x-bg" begin="00:11.500" end="00:13.500">
                  <span begin="00:11.500" end="00:12.200">(oh</span>
                  <span begin="00:12.200" end="00:13.500">yeah)</span>
                </span>
              </p>
            </div>
          </body>
        </tt>
        "#;

        let lyrics = parse_ttml(xml).expect("TTML should parse");
        assert_eq!(lyrics.source, Some(LyricsSource::Amll));
        assert_eq!(lyrics.kind, LyricsKind::Syllable);
        assert!(lyrics.synced);
        let line = &lyrics.lines[0];
        assert!(line.opposite_aligned);
        assert_eq!(line.text, "Hello world");
        assert_eq!(line.transliterated.as_deref(), Some("Hello world"));
        assert_eq!(line.words.len(), 3);
        assert!(line.words[0].is_part_of_word);
        assert_eq!(line.words[0].end_ms, Some(10_300));
        assert!(!line.words[1].is_part_of_word);
        assert_eq!(line.words[2].start, 6);
        assert_eq!(line.background.len(), 1);
        assert_eq!(line.background[0].text, "(oh yeah)");
    }

    #[test]
    fn rejects_malformed_xml_and_handles_line_timing() {
        assert!(parse_ttml("<tt><broken").is_none());
        let line_xml = r#"
        <tt xmlns="http://www.w3.org/ns/ttml">
          <body><div><p begin="00:02.500" end="00:05.000"><span>Line only</span></p></div></body>
        </tt>
        "#;
        let lyrics = parse_ttml(line_xml).unwrap();
        assert_eq!(lyrics.kind, LyricsKind::Line);
        assert_eq!(lyrics.lines[0].at_ms, Some(2_500));
        assert_eq!(lyrics.lines[0].text, "Line only");
    }
}
