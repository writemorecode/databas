use std::collections::BTreeSet;
use std::path::Path;

use databas::relational::Value;

mod value;

pub struct Case<'a> {
    pub name: &'a str,
    pub steps: Vec<Step<'a>>,
}

pub struct Step<'a> {
    pub line: usize,
    pub action: Action<'a>,
}

pub enum Action<'a> {
    Sql { session: &'a str, sql: String, params: Option<Vec<Value>>, result: SqlResult<'a> },
    Check { name: &'a str, expected: Expected },
    Resume { session: &'a str, expected: Expected },
    Stop,
}

pub enum SqlResult<'a> {
    Expect(Expected),
    Save(&'a str),
    Wait,
}

pub enum Expected {
    Success,
    Exact(String),
}

pub fn parse<'a>(path: &Path, source: &'a str) -> Result<Vec<Case<'a>>, String> {
    let mut lines = source.lines().enumerate().map(|(index, line)| (index + 1, line)).peekable();
    let mut cases: Vec<Case<'_>> = Vec::new();
    let mut names = BTreeSet::new();
    let mut waiting = BTreeSet::new();
    let mut saved = BTreeSet::new();

    while let Some((line, directive)) = lines.next() {
        if is_separator(directive) {
            continue;
        }
        let invalid = |message: &str| format!("{}:{line}: {message}", path.display());
        if let Some(name) = directive.strip_prefix("case ") {
            let name = parse_name(name).ok_or_else(|| invalid("invalid case name"))?;
            if cases.last().is_some_and(|case| case.steps.is_empty()) {
                return Err(invalid("previous case has no steps"));
            }
            if !waiting.is_empty() {
                return Err(invalid("previous case has unresumed sessions"));
            }
            if !saved.is_empty() {
                return Err(invalid("previous case has unchecked saved results"));
            }
            if !names.insert(name) {
                return Err(invalid(&format!("duplicate case name {name}")));
            }
            cases.push(Case { name, steps: Vec::new() });
            continue;
        }

        let case = cases.last_mut().ok_or_else(|| invalid("expected 'case NAME'"))?;
        let action = if directive == "sql" || directive.starts_with("sql ") {
            let session = match directive.strip_prefix("sql ") {
                Some(name) => parse_name(name).ok_or_else(|| invalid("invalid session name"))?,
                None => "main",
            };
            if waiting.contains(session) {
                return Err(invalid("resume the session before reusing it"));
            }
            let sql = block(&mut lines);
            if sql.trim().is_empty() {
                return Err(invalid("expected an indented SQL block"));
            }
            skip_separators(&mut lines);
            let params = if lines.next_if(|(_, line)| *line == "params").is_some() {
                let mut values = Vec::new();
                while let Some((line, text)) = lines.next_if(|(_, text)| text.starts_with("  ")) {
                    let text = text.trim();
                    let value = value::parse(text).map_err(|error| {
                        format!(
                            "{}:{line}: invalid parameter value {text:?}: {error}",
                            path.display()
                        )
                    })?;
                    values.push(value);
                }
                skip_separators(&mut lines);
                Some(values)
            } else {
                None
            };
            let (result_line, result_directive) = lines.next().ok_or_else(|| {
                invalid("expected 'expect RESULT', 'wait' or 'save NAME' after SQL or params")
            })?;
            let invalid_result = |message| format!("{}:{result_line}: {message}", path.display());
            let result = if result_directive == "wait" {
                waiting.insert(session);
                SqlResult::Wait
            } else if let Some(name) = result_directive.strip_prefix("save ") {
                let name = parse_name(name).ok_or_else(|| invalid_result("invalid result name"))?;
                if !saved.insert(name) {
                    return Err(invalid_result("result name is already in use"));
                }
                SqlResult::Save(name)
            } else {
                SqlResult::Expect(
                    expectation(result_directive, &mut lines).map_err(invalid_result)?,
                )
            };
            Action::Sql { session, sql, params, result }
        } else if let Some(session) = directive.strip_prefix("resume ") {
            if !waiting.remove(session) {
                return Err(invalid("session is not waiting"));
            }
            skip_separators(&mut lines);
            let (line, directive) =
                lines.next().ok_or_else(|| invalid("expected 'expect RESULT' after resume"))?;
            let expected = expectation(directive, &mut lines)
                .map_err(|message| format!("{}:{line}: {message}", path.display()))?;
            Action::Resume { session, expected }
        } else if let Some(name) = directive.strip_prefix("check ") {
            let name = parse_name(name).ok_or_else(|| invalid("invalid result name"))?;
            if !saved.remove(name) {
                return Err(invalid(&format!("no saved result named {name}")));
            }
            skip_separators(&mut lines);
            let (result_line, directive) =
                lines.next().ok_or_else(|| invalid("expected 'expect RESULT' after check"))?;
            let expected = expectation(directive, &mut lines)
                .map_err(|message| format!("{}:{result_line}: {message}", path.display()))?;
            Action::Check { name, expected }
        } else if directive == "stop" {
            Action::Stop
        } else {
            return Err(invalid(
                "expected 'case NAME', 'sql [SESSION]', 'resume SESSION', 'check NAME', or 'stop'",
            ));
        };
        case.steps.push(Step { line, action });
    }

    let Some(last) = cases.last() else {
        return Err(format!("{}: no cases found", path.display()));
    };
    if last.steps.is_empty() {
        return Err(format!("{}: case {} has no steps", path.display(), last.name));
    }
    if !waiting.is_empty() {
        return Err(format!("{}: case {} has unresumed sessions", path.display(), last.name));
    }
    if !saved.is_empty() {
        return Err(format!("{}: case {} has unchecked saved results", path.display(), last.name));
    }
    Ok(cases)
}

fn parse_name(name: &str) -> Option<&str> {
    (!name.is_empty()
        && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')))
    .then_some(name)
}

fn is_separator(line: &str) -> bool {
    line.trim().is_empty() || line.starts_with('#')
}

fn skip_separators<'a>(lines: &mut std::iter::Peekable<impl Iterator<Item = (usize, &'a str)>>) {
    while lines.next_if(|(_, line)| is_separator(line)).is_some() {}
}

fn block<'a>(lines: &mut std::iter::Peekable<impl Iterator<Item = (usize, &'a str)>>) -> String {
    let mut body = Vec::new();
    while let Some((_, line)) = lines.next_if(|(_, line)| line.starts_with("  ") || line.is_empty())
    {
        body.push(line.strip_prefix("  ").unwrap_or(line));
    }
    body.join("\n").trim_end_matches('\n').to_owned()
}

fn expectation<'a>(
    directive: &str,
    lines: &mut std::iter::Peekable<impl Iterator<Item = (usize, &'a str)>>,
) -> Result<Expected, &'static str> {
    let kind = directive.strip_prefix("expect ").ok_or("expected 'expect RESULT'")?;
    let body = block(lines);
    match kind {
        "rows" | "plan" | "parse error" | "planning error" | "execution error"
        | "transaction error" | "session error" | "parameter error" | "io error" => {
            if body.trim().is_empty() {
                return Err("expected an indented result block");
            }
            Ok(Expected::Exact(format!("{kind}\n{body}")))
        }
        _ => {
            if !body.is_empty() {
                return Err("this expectation does not take a result block");
            }
            match kind {
                "ok" => Ok(Expected::Success),
                "schema" | "command" => Ok(Expected::Exact(kind.to_owned())),
                _ => {
                    match kind.strip_prefix("affected ").and_then(|count| count.parse::<u64>().ok())
                    {
                        Some(count) => Ok(Expected::Exact(format!("affected {count}"))),
                        None => Err("unknown result kind"),
                    }
                }
            }
        }
    }
}
