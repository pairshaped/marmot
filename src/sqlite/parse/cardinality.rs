use std::collections::BTreeSet;

use super::{
    TableRef, collect_balanced_parens, identifier_from_token, parse_ctes, parse_table_binding,
    take_until_top_level_keywords, token_is_word,
};
use crate::sqlite::tokenize::{Token, tokenize_spans};

pub(crate) enum CardinalityEvidence {
    LimitOne,
    KeyEqualities {
        table: TableRef,
        columns: BTreeSet<String>,
    },
}

/// Recognize only clauses whose complete shape is known. SQLite has already
/// prepared this SQL. Key evidence still needs schema and collation checks.
pub(crate) fn cardinality_evidence(sql: &str) -> Option<CardinalityEvidence> {
    // SQLite can treat non-ASCII whitespace as part of an identifier. Its
    // extended variable names can also absorb punctuation, including parens.
    // Refuse those forms before using the shared tokenizer's clause boundaries.
    if sql.chars().any(|ch| !ch.is_ascii() && ch.is_whitespace()) {
        return None;
    }
    let mut tokens = Vec::new();
    for span in tokenize_spans(sql) {
        if matches!(span.token, Token::ParamNamed { .. })
            && sql
                .as_bytes()
                .get(span.end)
                .is_some_and(|byte| !byte.is_ascii() || matches!(byte, b'(' | b':' | b'$'))
        {
            return None;
        }
        tokens.push(span.token);
    }

    let (ctes, body) = parse_ctes(&tokens);
    let (select, rest) = body.split_first()?;
    if !token_is_word(select, "SELECT") {
        return None;
    }
    let (_, limit) = take_until_top_level_keywords(rest, &["LIMIT"]);
    if let [_, Token::Number(count)] = limit
        && count == "1"
    {
        return Some(CardinalityEvidence::LimitOne);
    }

    // CTEs can shadow a table. A compound can append rows after a safe arm.
    let (_, compound) = take_until_top_level_keywords(rest, &["UNION", "INTERSECT", "EXCEPT"]);
    if !ctes.is_empty() || !compound.is_empty() {
        return None;
    }
    let (_, from) = take_until_top_level_keywords(rest, &["FROM"]);
    let (relation, where_clause) = take_until_top_level_keywords(from.get(1..)?, &["WHERE"]);
    let (binding, next) = parse_table_binding(relation, 0)?;
    if next != relation.len() {
        return None;
    }
    let (predicate, _) = take_until_top_level_keywords(
        where_clause.get(1..)?,
        &["GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT"],
    );
    let qualifier = binding.alias.as_deref().unwrap_or(&binding.table.name);
    let columns = equality_columns(predicate, qualifier)?;
    Some(CardinalityEvidence::KeyEqualities {
        table: binding.table,
        columns,
    })
}

fn equality_columns(predicate: &[Token], qualifier: &str) -> Option<BTreeSet<String>> {
    let mut columns = BTreeSet::new();
    let mut pending = vec![predicate];
    while let Some(predicate) = pending.pop() {
        let (left, rest) = take_until_top_level_keywords(unparenthesized(predicate), &["AND"]);
        if !rest.is_empty() {
            pending.push(left);
            pending.push(&rest[1..]);
            continue;
        }
        let index = left.iter().position(|token| *token == Token::Eq)?;
        let (lhs, op_rhs) = left.split_at(index);
        let rhs = &op_rhs[1..];
        let rhs = rhs.strip_prefix(&[Token::Eq]).unwrap_or(rhs);
        let (lhs, rhs) = (unparenthesized(lhs), unparenthesized(rhs));
        // Bare columns keep their affinity and default collation. Parameters
        // and literals have no competing affinity and are fixed for the scan.
        let column = if is_fixed(rhs) {
            column_name(lhs, qualifier)
        } else if is_fixed(lhs) {
            column_name(rhs, qualifier)
        } else {
            None
        }?;
        columns.insert(column.to_ascii_lowercase());
    }
    Some(columns)
}

fn unparenthesized(mut tokens: &[Token]) -> &[Token] {
    while matches!(tokens.first(), Some(Token::OpenParen)) {
        let (inner, next) = collect_balanced_parens(tokens, 0);
        if next != tokens.len() {
            break;
        }
        tokens = inner;
    }
    tokens
}

fn column_name<'a>(tokens: &'a [Token], qualifier: &str) -> Option<&'a str> {
    match tokens {
        // These bare words are always literals, even if a column uses that name.
        // TRUE and FALSE instead resolve to existing columns before becoming literals.
        [column]
            if ["NULL", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP"]
                .iter()
                .any(|literal| token_is_word(column, literal)) =>
        {
            None
        }
        [column] => identifier_from_token(column),
        [table, Token::Dot, column]
            if identifier_from_token(table)?.eq_ignore_ascii_case(qualifier) =>
        {
            identifier_from_token(column)
        }
        _ => None,
    }
}

fn is_fixed(tokens: &[Token]) -> bool {
    matches!(
        tokens,
        [Token::ParamAnon
            | Token::ParamNumbered { .. }
            | Token::ParamNamed { .. }
            | Token::Number(_)
            | Token::StringLit(_)]
            | [Token::Plus | Token::Minus, Token::Number(_)]
    ) || matches!(tokens, [token] if token_is_word(token, "NULL"))
}
