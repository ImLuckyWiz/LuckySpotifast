//! NetEase Cloud Music YRC syllable-level lyrics parser (zero regex).

use super::{Lyrics, LyricsKind, LyricsSource, RawSyllable, build_line_from_syllables};

/// Parses NetEase YRC lyrics (`[line_start_ms,line_dur_ms](word_start_ms,word_dur_ms,0)text`)
/// into Spotifast's `Lyrics` model.
pub fn parse_yrc(yrc_text: &str) -> Option<Lyrics> {
    if yrc_text.trim().is_empty() {
        return None;
    }

    let mut lines = Vec::new();
    for raw_line in yrc_text.lines() {
        let Some((line_start_ms, rest)) = parse_header(raw_line) else {
            continue;
        };

        let mut syllables: Vec<RawSyllable> = Vec::new();
        let mut cursor = rest;
        while let Some((word_start, word_dur, raw_text, next)) = parse_word_entry(cursor) {
            cursor = next;
            let has_leading_space = raw_text.starts_with(char::is_whitespace);
            let has_trailing_space = raw_text.ends_with(char::is_whitespace);
            let text = raw_text.trim();
            if text.is_empty() {
                if (has_leading_space || has_trailing_space)
                    && let Some(prev) = syllables.last_mut()
                {
                    prev.is_part_of_word = false;
                }
                continue;
            }
            if has_leading_space && let Some(prev) = syllables.last_mut() {
                prev.is_part_of_word = false;
            }
            if word_dur == 0 && !syllables.is_empty() && is_punct_only(text) {
                if let Some(prev) = syllables.last_mut() {
                    prev.text.push_str(text);
                    if has_trailing_space {
                        prev.is_part_of_word = false;
                    }
                }
                continue;
            }
            syllables.push(RawSyllable {
                text: text.to_string(),
                transliterated: None,
                at_ms: word_start,
                end_ms: word_start.saturating_add(word_dur),
                is_part_of_word: !has_trailing_space,
            });
        }

        if let Some(last) = syllables.last_mut() {
            last.is_part_of_word = false;
        }
        if let Some(mut line) = build_line_from_syllables(syllables, false, None, Vec::new()) {
            line.at_ms = Some(line_start_ms);
            lines.push(line);
        }
    }

    if lines.is_empty() {
        return None;
    }
    lines.sort_by_key(|l| l.at_ms);

    Some(Lyrics {
        lines,
        synced: true,
        instrumental: false,
        source: Some(LyricsSource::NetEase),
        kind: LyricsKind::Syllable,
    })
}

fn parse_header(line: &str) -> Option<(u32, &str)> {
    let inner = line.strip_prefix('[')?;
    let close = inner.find(']')?;
    let body = &inner[..close];
    let (start_s, dur_s) = body.split_once(',')?;
    if !all_digits(start_s) || !all_digits(dur_s) {
        return None;
    }
    let start_ms: u32 = start_s.parse().ok()?;
    let _dur_ms: u32 = dur_s.parse().ok()?;
    Some((start_ms, &inner[close + 1..]))
}

fn parse_word_entry(input: &str) -> Option<(u32, u32, &str, &str)> {
    let open = input.find('(')?;
    let after_open = &input[open + 1..];
    let close = after_open.find(')')?;
    let tuple = &after_open[..close];
    let mut parts = tuple.split(',');
    let start_s = parts.next()?;
    let dur_s = parts.next()?;
    let third_s = parts.next()?;
    if parts.next().is_some() || !all_digits(start_s) || !all_digits(dur_s) || !all_digits(third_s)
    {
        // Skip false `(` and search after it.
        return parse_word_entry(after_open);
    }
    let start_ms: u32 = start_s.parse().ok()?;
    let dur_ms: u32 = dur_s.parse().ok()?;
    let after_close = &after_open[close + 1..];
    let text_end = after_close.find('(').unwrap_or(after_close.len());
    Some((start_ms, dur_ms, &after_close[..text_end], &after_close[text_end..]))
}

fn all_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn is_punct_only(s: &str) -> bool {
    !s.is_empty()
        && s.chars()
            .all(|c| c.is_whitespace() || matches!(c, ',' | '.' | '!' | '?' | ')'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_yrc_syllables_and_folds_zero_duration_punctuation() {
        let yrc = "[18310,2730](18310,450,0)Good (18760,540,0)times(19300,0,0), \n\
                   [21040,2910](21040,690,0)I'm(21730,420,0) going(22150,200,0) to(22350,300,0)night";
        let lyrics = parse_yrc(yrc).expect("YRC should parse");
        assert_eq!(lyrics.source, Some(LyricsSource::NetEase));
        assert_eq!(lyrics.kind, LyricsKind::Syllable);
        assert_eq!(lyrics.lines.len(), 2);
        assert_eq!(lyrics.lines[0].text, "Good times,");
        assert_eq!(lyrics.lines[0].words.len(), 2);
        assert_eq!(lyrics.lines[0].words[0].end_ms, Some(18_760));
        assert_eq!(lyrics.lines[1].text, "I'm going tonight");
        assert!(lyrics.lines[1].words[2].is_part_of_word);
    }

    #[test]
    fn ignores_non_yrc_lines() {
        assert!(parse_yrc("[ar:Artist]\n{\"t\":0,\"c\":[]}\n").is_none());
    }
}
