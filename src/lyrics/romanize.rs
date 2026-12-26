//! Lightweight offline romanization fallback for lyrics lines lacking
//! provider-supplied transliterations (e.g. Spicy `TransliteratedText` or AMLL `x-roman`).
//!
//! - Korean Hangul: algorithmic Revised Romanization with liaison/assimilation rules.
//! - Japanese Kana: Modified Hepburn romanization (kanji relies on provider `x-roman`).
//! - Chinese Hanzi: plain pinyin via `pinyin`.

use pinyin::ToPinyin;

use super::Lyrics;

#[inline]
fn is_hangul_syllable(c: char) -> bool {
    matches!(c, '\u{AC00}'..='\u{D7A3}')
}

#[inline]
fn is_hangul(c: char) -> bool {
    is_hangul_syllable(c) || matches!(c, '\u{1100}'..='\u{11FF}' | '\u{3130}'..='\u{318F}')
}

#[inline]
fn is_kana(c: char) -> bool {
    matches!(
        c,
        '\u{3040}'..='\u{309F}' | '\u{30A0}'..='\u{30FF}' | '\u{31F0}'..='\u{31FF}'
    )
}

#[inline]
fn is_han(c: char) -> bool {
    matches!(
        c,
        '\u{4E00}'..='\u{9FFF}' | '\u{3400}'..='\u{4DBF}' | '\u{F900}'..='\u{FAFF}'
    )
}

#[inline]
fn has_cjk_or_hangul(s: &str) -> bool {
    s.chars().any(|c| is_hangul(c) || is_kana(c) || is_han(c))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LineScript {
    Japanese,
    Korean,
    Chinese,
}

fn detect_line_script(text: &str, doc_has_kana: bool) -> Option<LineScript> {
    let mut saw_hangul = false;
    let mut saw_kana = false;
    let mut saw_han = false;
    for ch in text.chars() {
        if is_hangul(ch) {
            saw_hangul = true;
        } else if is_kana(ch) {
            saw_kana = true;
        } else if is_han(ch) {
            saw_han = true;
        }
    }
    if saw_kana || (doc_has_kana && saw_han && !saw_hangul) {
        Some(LineScript::Japanese)
    } else if saw_hangul {
        Some(LineScript::Korean)
    } else if saw_han {
        Some(LineScript::Chinese)
    } else {
        None
    }
}

/// Populates `transliterated` on every line (and background vocal line) that
/// does not already carry a provider-supplied transliteration.
pub fn populate_romanization(lyrics: &mut Lyrics) {
    if lyrics.lines.is_empty() {
        return;
    }
    let doc_has_kana = lyrics.lines.iter().any(|l| l.text.chars().any(is_kana));
    for line in &mut lyrics.lines {
        if line
            .transliterated
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
        {
            line.transliterated = romanize_line(&line.text, doc_has_kana);
        }
        for bg in &mut line.background {
            if bg
                .transliterated
                .as_deref()
                .is_none_or(|s| s.trim().is_empty())
            {
                bg.transliterated = romanize_line(&bg.text, doc_has_kana);
            }
        }
    }
}

/// Romanizes a single line based on its detected script. Returns `None` for
/// Latin/ASCII-only text or lines containing untransliterable kanji when no
/// provider transliteration is available.
pub fn romanize_line(text: &str, doc_has_kana: bool) -> Option<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() || !has_cjk_or_hangul(trimmed) {
        return None;
    }
    let script = detect_line_script(trimmed, doc_has_kana)?;
    let out = match script {
        LineScript::Korean => romanize_korean_line(trimmed),
        LineScript::Japanese => {
            if trimmed.chars().any(is_hangul) {
                romanize_mixed_hangul_and_kana(trimmed)
            } else {
                // Without a morphological dictionary we still romanize pure kana
                // cleanly; mixed kanji+kana lines pass kanji through verbatim
                // unless a provider supplied `x-roman`.
                normalize_punct(&kana_to_romaji(trimmed))
            }
        }
        LineScript::Chinese => romanize_chinese_line(trimmed),
    };
    let normalized = clean_joined_spacing(&out);
    if normalized.is_empty() || normalized == trimmed {
        None
    } else {
        Some(normalized)
    }
}

fn romanize_mixed_hangul_and_kana(text: &str) -> String {
    let mut out = String::new();
    let mut buf = String::new();
    let mut buf_is_hangul: Option<bool> = None;

    let flush = |buf: &mut String, is_ko: bool, out: &mut String| {
        if buf.is_empty() {
            return;
        }
        let piece = if is_ko {
            romanize_korean_line(buf)
        } else {
            normalize_punct(&kana_to_romaji(buf))
        };
        if !out.is_empty()
            && !out.ends_with(' ')
            && !piece.starts_with(' ')
            && !piece.chars().next().is_some_and(is_closing_punct)
        {
            out.push(' ');
        }
        out.push_str(&piece);
        buf.clear();
    };

    for ch in text.chars() {
        let ch_hangul = is_hangul_syllable(ch);
        match buf_is_hangul {
            Some(prev) if prev == ch_hangul || (!ch_hangul && ch.is_ascii_whitespace()) => {
                buf.push(ch);
            }
            Some(prev) => {
                flush(&mut buf, prev, &mut out);
                buf.push(ch);
                buf_is_hangul = Some(ch_hangul);
            }
            None => {
                buf.push(ch);
                buf_is_hangul = Some(ch_hangul);
            }
        }
    }
    if let Some(prev) = buf_is_hangul {
        flush(&mut buf, prev, &mut out);
    }
    out
}

// ---- Japanese Kana -> Modified Hepburn -------------------------------------

#[inline]
fn to_katakana_char(c: char) -> char {
    match c {
        '\u{3041}'..='\u{3096}' => char::from_u32(c as u32 + 0x60).unwrap_or(c),
        '\u{309D}' => '\u{30FD}',
        '\u{309E}' => '\u{30FE}',
        _ => c,
    }
}

fn kana_to_romaji(input: &str) -> String {
    let chars: Vec<char> = input.chars().map(to_katakana_char).collect();
    let mut out = String::with_capacity(chars.len() * 2);
    let mut i = 0;

    while i < chars.len() {
        let c = chars[i];
        if c == 'ッ' {
            if let Some((next_rom, _)) = match_kana_at(&chars, i + 1) {
                if next_rom.starts_with("ch") {
                    out.push('t');
                } else if let Some(first) = next_rom.chars().next()
                    && first.is_ascii_alphabetic()
                    && !is_ascii_vowel(first)
                {
                    out.push(first);
                }
            }
            i += 1;
            continue;
        }
        if c == 'ン' {
            let needs_apostrophe = match_kana_at(&chars, i + 1)
                .and_then(|(next_rom, _)| next_rom.chars().next())
                .is_some_and(|ch| is_ascii_vowel(ch) || ch == 'y');
            out.push('n');
            if needs_apostrophe {
                out.push('\'');
            }
            i += 1;
            continue;
        }
        if c == 'ー' {
            if let Some(last_vowel) = out.chars().rev().find(|ch| ch.is_ascii_alphabetic())
                && is_ascii_vowel(last_vowel)
            {
                out.push(last_vowel);
            }
            i += 1;
            continue;
        }
        if let Some((rom, consumed)) = match_kana_at(&chars, i) {
            out.push_str(rom);
            i += consumed;
        } else {
            out.push(c);
            i += 1;
        }
    }
    out
}

#[inline]
fn is_ascii_vowel(c: char) -> bool {
    matches!(c.to_ascii_lowercase(), 'a' | 'i' | 'u' | 'e' | 'o')
}

fn match_kana_at(chars: &[char], idx: usize) -> Option<(&'static str, usize)> {
    if idx >= chars.len() {
        return None;
    }
    if idx + 1 < chars.len()
        && let Some(rom) = match_katakana_digraph(chars[idx], chars[idx + 1])
    {
        return Some((rom, 2));
    }
    match_katakana_single(chars[idx]).map(|rom| (rom, 1))
}

fn match_katakana_digraph(a: char, b: char) -> Option<&'static str> {
    Some(match (a, b) {
        ('キ', 'ャ') => "kya",
        ('キ', 'ュ') => "kyu",
        ('キ', 'ョ') => "kyo",
        ('シ', 'ャ') => "sha",
        ('シ', 'ュ') => "shu",
        ('シ', 'ェ') => "she",
        ('シ', 'ョ') => "sho",
        ('チ', 'ャ') => "cha",
        ('チ', 'ュ') => "chu",
        ('チ', 'ェ') => "che",
        ('チ', 'ョ') => "cho",
        ('ニ', 'ャ') => "nya",
        ('ニ', 'ュ') => "nyu",
        ('ニ', 'ョ') => "nyo",
        ('ヒ', 'ャ') => "hya",
        ('ヒ', 'ュ') => "hyu",
        ('ヒ', 'ョ') => "hyo",
        ('ミ', 'ャ') => "mya",
        ('ミ', 'ュ') => "myu",
        ('ミ', 'ョ') => "myo",
        ('リ', 'ャ') => "rya",
        ('リ', 'ュ') => "ryu",
        ('リ', 'ョ') => "ryo",
        ('ギ', 'ャ') => "gya",
        ('ギ', 'ュ') => "gyu",
        ('ギ', 'ョ') => "gyo",
        ('ジ', 'ャ') | ('ヂ', 'ャ') => "ja",
        ('ジ', 'ュ') | ('ヂ', 'ュ') => "ju",
        ('ジ', 'ェ') => "je",
        ('ジ', 'ョ') | ('ヂ', 'ョ') => "jo",
        ('ビ', 'ャ') => "bya",
        ('ビ', 'ュ') => "byu",
        ('ビ', 'ョ') => "byo",
        ('ピ', 'ャ') => "pya",
        ('ピ', 'ュ') => "pyu",
        ('ピ', 'ョ') => "pyo",
        ('テ', 'ィ') => "ti",
        ('テ', 'ュ') => "tyu",
        ('デ', 'ィ') => "di",
        ('デ', 'ュ') => "dyu",
        ('ト', 'ゥ') => "tu",
        ('ド', 'ゥ') => "du",
        ('フ', 'ァ') => "fa",
        ('フ', 'ィ') => "fi",
        ('フ', 'ェ') => "fe",
        ('フ', 'ォ') => "fo",
        ('フ', 'ュ') => "fyu",
        ('ヴ', 'ァ') => "va",
        ('ヴ', 'ィ') => "vi",
        ('ヴ', 'ェ') => "ve",
        ('ヴ', 'ォ') => "vo",
        ('ウ', 'ィ') => "wi",
        ('ウ', 'ェ') => "we",
        ('ウ', 'ォ') => "wo",
        ('ツ', 'ァ') => "tsa",
        ('ツ', 'ィ') => "tsi",
        ('ツ', 'ェ') => "tse",
        ('ツ', 'ォ') => "tso",
        _ => return None,
    })
}

fn match_katakana_single(c: char) -> Option<&'static str> {
    Some(match c {
        'ア' | 'ァ' => "a",
        'イ' | 'ィ' => "i",
        'ウ' | 'ゥ' => "u",
        'エ' | 'ェ' => "e",
        'オ' | 'ォ' => "o",
        'カ' | 'ヵ' => "ka",
        'キ' => "ki",
        'ク' => "ku",
        'ケ' | 'ヶ' => "ke",
        'コ' => "ko",
        'サ' => "sa",
        'シ' => "shi",
        'ス' => "su",
        'セ' => "se",
        'ソ' => "so",
        'タ' => "ta",
        'チ' => "chi",
        'ツ' => "tsu",
        'テ' => "te",
        'ト' => "to",
        'ナ' => "na",
        'ニ' => "ni",
        'ヌ' => "nu",
        'ネ' => "ne",
        'ノ' => "no",
        'ハ' => "ha",
        'ヒ' => "hi",
        'フ' => "fu",
        'ヘ' => "he",
        'ホ' => "ho",
        'マ' => "ma",
        'ミ' => "mi",
        'ム' => "mu",
        'メ' => "me",
        'モ' => "mo",
        'ヤ' | 'ャ' => "ya",
        'ユ' | 'ュ' => "yu",
        'ヨ' | 'ョ' => "yo",
        'ラ' => "ra",
        'リ' => "ri",
        'ル' => "ru",
        'レ' => "re",
        'ロ' => "ro",
        'ワ' | 'ヮ' => "wa",
        'ヰ' => "wi",
        'ヱ' => "we",
        'ヲ' => "o",
        'ガ' => "ga",
        'ギ' => "gi",
        'グ' => "gu",
        'ゲ' => "ge",
        'ゴ' => "go",
        'ザ' => "za",
        'ジ' | 'ヂ' => "ji",
        'ズ' | 'ヅ' => "zu",
        'ゼ' => "ze",
        'ゾ' => "zo",
        'ダ' => "da",
        'デ' => "de",
        'ド' => "do",
        'バ' => "ba",
        'ビ' => "bi",
        'ブ' => "bu",
        'ベ' => "be",
        'ボ' => "bo",
        'パ' => "pa",
        'ピ' => "pi",
        'プ' => "pu",
        'ペ' => "pe",
        'ポ' => "po",
        'ヴ' => "vu",
        _ => return None,
    })
}

// ---- Korean Hangul -> Revised Romanization ---------------------------------

const KO_INITIALS: [&str; 19] = [
    "g", "kk", "n", "d", "tt", "r", "m", "b", "pp", "s", "ss", "", "j", "jj", "ch", "k", "t", "p",
    "h",
];

const KO_MEDIALS: [&str; 21] = [
    "a", "ae", "ya", "yae", "eo", "e", "yeo", "ye", "o", "wa", "wae", "oe", "yo", "u", "wo", "we",
    "wi", "yu", "eu", "ui", "i",
];

const KO_FINALS: [&str; 28] = [
    "", "k", "k", "k", "n", "n", "n", "t", "l", "k", "m", "l", "l", "l", "p", "l", "m", "p", "p",
    "t", "t", "ng", "t", "t", "k", "t", "p", "t",
];

#[inline]
fn decompose_hangul(c: char) -> (usize, usize, usize) {
    let s = (c as u32 - 0xAC00) as usize;
    (s / 588, (s % 588) / 28, s % 28)
}

#[inline]
fn is_y_or_i_vowel(vowel: usize) -> bool {
    matches!(vowel, 2 | 3 | 6 | 7 | 12 | 17 | 20)
}

fn romanize_korean_run(chars: &[char]) -> Vec<String> {
    if chars.is_empty() {
        return Vec::new();
    }
    let decomposed: Vec<(usize, usize, usize)> =
        chars.iter().copied().map(decompose_hangul).collect();
    let mut leads: Vec<&'static str> = decomposed.iter().map(|&(l, _, _)| KO_INITIALS[l]).collect();
    let mut tails: Vec<&'static str> = decomposed.iter().map(|&(_, _, t)| KO_FINALS[t]).collect();

    for i in 0..decomposed.len().saturating_sub(1) {
        let (_, _, prev_tail) = decomposed[i];
        let (next_lead, next_vowel, _) = decomposed[i + 1];
        if prev_tail == 0 {
            continue;
        }
        if next_lead == 11 {
            match prev_tail {
                1 => {
                    tails[i] = "";
                    leads[i + 1] = "g";
                }
                2 => {
                    tails[i] = "";
                    leads[i + 1] = "kk";
                }
                3 => {
                    tails[i] = "k";
                    leads[i + 1] = "s";
                }
                4 => {
                    tails[i] = "";
                    leads[i + 1] = "n";
                }
                5 => {
                    tails[i] = "n";
                    leads[i + 1] = "j";
                }
                6 => {
                    tails[i] = "n";
                    leads[i + 1] = "";
                }
                7 => {
                    tails[i] = "";
                    leads[i + 1] = if is_y_or_i_vowel(next_vowel) { "j" } else { "d" };
                }
                8 => {
                    tails[i] = "";
                    leads[i + 1] = "r";
                }
                9 => {
                    tails[i] = "l";
                    leads[i + 1] = "g";
                }
                10 => {
                    tails[i] = "l";
                    leads[i + 1] = "m";
                }
                11 => {
                    tails[i] = "l";
                    leads[i + 1] = "b";
                }
                12 => {
                    tails[i] = "l";
                    leads[i + 1] = "s";
                }
                13 => {
                    tails[i] = "l";
                    leads[i + 1] = if is_y_or_i_vowel(next_vowel) { "ch" } else { "t" };
                }
                14 => {
                    tails[i] = "l";
                    leads[i + 1] = "p";
                }
                15 => {
                    tails[i] = "l";
                    leads[i + 1] = "";
                }
                16 => {
                    tails[i] = "";
                    leads[i + 1] = "m";
                }
                17 => {
                    tails[i] = "";
                    leads[i + 1] = "b";
                }
                18 => {
                    tails[i] = "p";
                    leads[i + 1] = "s";
                }
                19 => {
                    tails[i] = "";
                    leads[i + 1] = "s";
                }
                20 => {
                    tails[i] = "";
                    leads[i + 1] = "ss";
                }
                21 => {
                    tails[i] = "ng";
                    leads[i + 1] = "";
                }
                22 => {
                    tails[i] = "";
                    leads[i + 1] = "j";
                }
                23 => {
                    tails[i] = "";
                    leads[i + 1] = "ch";
                }
                24 => {
                    tails[i] = "";
                    leads[i + 1] = "k";
                }
                25 => {
                    tails[i] = "";
                    leads[i + 1] = if is_y_or_i_vowel(next_vowel) { "ch" } else { "t" };
                }
                26 => {
                    tails[i] = "";
                    leads[i + 1] = "p";
                }
                27 => {
                    tails[i] = "";
                    leads[i + 1] = "";
                }
                _ => {}
            }
            continue;
        }
        if matches!(prev_tail, 6 | 15 | 27) && matches!(next_lead, 0 | 3 | 12) {
            tails[i] = match prev_tail {
                6 => "n",
                15 => "l",
                _ => "",
            };
            leads[i + 1] = match next_lead {
                0 => "k",
                3 => "t",
                12 => "ch",
                _ => leads[i + 1],
            };
            continue;
        }
        if next_lead == 18 && matches!(prev_tail, 1 | 2 | 7 | 9 | 11 | 17 | 22) {
            tails[i] = match prev_tail {
                9 | 11 => "l",
                _ => "",
            };
            leads[i + 1] = match prev_tail {
                1 | 2 | 9 => "k",
                7 => "t",
                11 | 17 => "p",
                22 => "ch",
                _ => leads[i + 1],
            };
            continue;
        }
        if matches!(next_lead, 2 | 6) {
            match prev_tail {
                1 | 2 | 3 | 9 | 24 => tails[i] = "ng",
                7 | 19 | 20 | 22 | 23 | 25 | 27 => tails[i] = "n",
                14 | 17 | 18 | 26 => tails[i] = "m",
                _ => {}
            }
        }
        if (prev_tail == 4 && next_lead == 5)
            || (matches!(prev_tail, 8 | 15) && next_lead == 2)
            || (prev_tail == 8 && next_lead == 5)
        {
            tails[i] = "l";
            leads[i + 1] = "l";
        }
    }

    decomposed
        .into_iter()
        .enumerate()
        .map(|(i, (_, vowel, _))| format!("{}{}{}", leads[i], KO_MEDIALS[vowel], tails[i]))
        .collect()
}

fn romanize_korean_line(text: &str) -> String {
    let mut out = String::with_capacity(text.len() * 2);
    let mut run: Vec<char> = Vec::new();
    let flush = |run: &mut Vec<char>, out: &mut String| {
        if run.is_empty() {
            return;
        }
        for piece in romanize_korean_run(run) {
            out.push_str(&piece);
        }
        run.clear();
    };
    for ch in text.chars() {
        if is_hangul_syllable(ch) {
            run.push(ch);
        } else {
            flush(&mut run, &mut out);
            out.push(ch);
        }
    }
    flush(&mut run, &mut out);
    normalize_punct(&out)
}

// ---- Chinese Hanzi -> Plain Pinyin -----------------------------------------

fn romanize_chinese_line(text: &str) -> String {
    let mut out = String::new();
    let mut prev_was_pinyin = false;
    for ch in text.chars() {
        if let Some(py) = ch.to_pinyin() {
            let plain = py.plain();
            if !out.is_empty()
                && !out.ends_with(' ')
                && (prev_was_pinyin
                    || out
                        .chars()
                        .last()
                        .is_some_and(|c| c.is_alphanumeric() && !is_opening_punct(c)))
            {
                out.push(' ');
            }
            out.push_str(plain);
            prev_was_pinyin = true;
        } else {
            let mapped = match ch {
                '，' => ',',
                '。' => '.',
                '！' => '!',
                '？' => '?',
                '　' => ' ',
                _ => ch,
            };
            if prev_was_pinyin && mapped.is_alphanumeric() && !out.ends_with(' ') {
                out.push(' ');
            }
            out.push(mapped);
            prev_was_pinyin = false;
        }
    }
    clean_joined_spacing(&out)
}

// ---- Punctuation & spacing -------------------------------------------------

#[inline]
fn is_opening_punct(c: char) -> bool {
    matches!(c, '(' | '[' | '{' | '「' | '『' | '（' | '［' | '“' | '‘')
}

#[inline]
fn is_closing_punct(c: char) -> bool {
    matches!(
        c,
        ',' | '.'
            | '!'
            | '?'
            | ')'
            | ']'
            | '}'
            | ':'
            | ';'
            | '、'
            | '。'
            | '！'
            | '？'
            | '」'
            | '』'
            | '）'
            | '］'
            | '，'
            | '”'
            | '’'
            | '\''
            | '"'
    )
}

fn normalize_punct(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '、' | '，' => out.push(','),
            '。' => out.push('.'),
            '！' => out.push('!'),
            '？' => out.push('?'),
            '（' => out.push('('),
            '）' => out.push(')'),
            '［' => out.push('['),
            '］' => out.push(']'),
            '「' | '」' | '『' | '』' => out.push('"'),
            '〜' | '～' => out.push('~'),
            '・' | '　' => out.push(' '),
            _ => out.push(ch),
        }
    }
    out
}

fn clean_joined_spacing(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for tok in s.split_whitespace() {
        if out.is_empty() {
            out.push_str(tok);
            continue;
        }
        let prev_open = out.chars().last().is_some_and(is_opening_punct);
        let next_close = tok.chars().next().is_some_and(is_closing_punct);
        if !prev_open && !next_close {
            out.push(' ');
        }
        out.push_str(tok);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lyrics::Line;

    #[test]
    fn romanizes_korean_kana_and_chinese_and_skips_latin() {
        assert_eq!(romanize_line("Hello world", false), None);
        assert_eq!(romanize_line("사랑해", false).as_deref(), Some("saranghae"));
        assert_eq!(
            romanize_line("ありがとう", false).as_deref(),
            Some("arigatou")
        );
        assert_eq!(
            romanize_line("你好", false).as_deref(),
            Some("ni hao")
        );
    }

    #[test]
    fn never_overwrites_provider_transliteration() {
        let mut lyrics = Lyrics {
            lines: vec![
                Line {
                    text: "사랑해".into(),
                    transliterated: Some("custom".into()),
                    ..Line::default()
                },
                Line {
                    text: "사랑해".into(),
                    background: vec![Line {
                        text: "ありがとう".into(),
                        ..Line::default()
                    }],
                    ..Line::default()
                },
            ],
            ..Lyrics::default()
        };
        populate_romanization(&mut lyrics);
        assert_eq!(lyrics.lines[0].transliterated.as_deref(), Some("custom"));
        assert_eq!(lyrics.lines[1].transliterated.as_deref(), Some("saranghae"));
        assert_eq!(
            lyrics.lines[1].background[0].transliterated.as_deref(),
            Some("arigatou")
        );
    }
}
