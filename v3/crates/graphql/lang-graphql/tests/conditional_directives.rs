use std::collections::BTreeMap;
use std::str::FromStr;

use lang_graphql::ast::common::Name;
use lang_graphql::http;
use lang_graphql::normalized_ast;
use lang_graphql::parser::Parser;
use lang_graphql::schema::{self, sdl};
use lang_graphql::validation::{self, NonNullGraphqlVariablesValidation};
use serde_json::{Value, json};

const SCHEMA: &str = r"
    type Query {
        phone: String
        other: String
        object: Obj
        count(n: Int!): Int
        condition(flag: Boolean): Boolean
    }
    type Obj { phone: String other: String }
    type Mutation { first: Int second: Int }
";

fn paths<S: schema::SchemaContext>(
    set: &normalized_ast::SelectionSet<'_, S>,
    prefix: &str,
    out: &mut Vec<String>,
) {
    for (alias, field) in &set.fields {
        assert!(!field.field_calls.is_empty());
        let path = format!("{prefix}{alias}");
        out.push(path.clone());
        paths(&field.selection_set, &format!("{path}."), out);
    }
}

fn selected(
    query: &str,
    variables: Value,
    operation: Option<&str>,
) -> Result<Vec<String>, validation::Error> {
    let schema = sdl::SDL::new(SCHEMA).unwrap().build_schema().unwrap();
    let Value::Object(variables) = variables else {
        panic!("test variables must be an object");
    };
    let request = http::Request {
        operation_name: operation.map(|name| Name::from_str(name).unwrap()),
        query: Parser::new(query).parse_executable_document().unwrap(),
        variables: variables
            .into_iter()
            .map(|(key, value)| (Name::from_str(&key).unwrap(), value))
            .collect::<BTreeMap<_, _>>(),
    };
    let normalized = validation::normalize_request(
        &sdl::SDLNamespacedGetter(),
        &schema,
        &request,
        NonNullGraphqlVariablesValidation::Validate,
    )?;
    let mut paths_out = Vec::new();
    paths(&normalized.selection_set, "", &mut paths_out);
    Ok(paths_out)
}

#[test]
fn literal_conditions_exclude_fields_and_allow_empty_results() {
    for (directive, expected) in [
        ("@skip(if: true)", vec![]),
        ("@skip(if: false)", vec!["phone"]),
        ("@include(if: true)", vec!["phone"]),
        ("@include(if: false)", vec![]),
    ] {
        assert_eq!(
            selected(&format!("{{ phone {directive} }}"), json!({}), None).unwrap(),
            expected,
            "{directive}"
        );
    }
    assert_eq!(
        selected("{ object { phone @skip(if: true) } }", json!({}), None).unwrap(),
        vec!["object"]
    );
    assert!(selected("{ object }", json!({}), None).is_err());
}

#[test]
fn skip_and_include_are_conjunctive_in_either_order() {
    for skip in [false, true] {
        for include in [false, true] {
            for directives in [
                format!("@skip(if: {skip}) @include(if: {include})"),
                format!("@include(if: {include}) @skip(if: {skip})"),
            ] {
                let expected = if !skip && include {
                    vec!["phone"]
                } else {
                    vec![]
                };
                assert_eq!(
                    selected(&format!("{{ phone {directives} }}"), json!({}), None).unwrap(),
                    expected,
                    "{directives}"
                );
            }
        }
    }
}

#[test]
fn named_and_inline_fragment_conditions_propagate_to_children() {
    let query = r"
        query($show: Boolean!) {
            ...Private @include(if: $show)
            ... @skip(if: true) { other }
            object { ... on Obj @include(if: false) { phone } other }
        }
        fragment Private on Query { phone object { phone } }
    ";
    assert_eq!(
        selected(query, json!({"show": false}), None).unwrap(),
        vec!["object", "object.other"]
    );
    assert_eq!(
        selected(query, json!({"show": true}), None).unwrap(),
        vec!["phone", "object", "object.phone", "object.other"]
    );
}

#[test]
fn repeated_fragment_spreads_respect_each_occurrence_condition() {
    let query = r"
        { ...Private @skip(if: true) other ...Private @include(if: true) }
        fragment Private on Query { phone }
    ";
    assert_eq!(
        selected(query, json!({}), None).unwrap(),
        vec!["other", "phone"]
    );
}

#[test]
fn selected_operation_uses_its_variables_and_defaults() {
    let query = r"
        query Hidden($show: Boolean! = false) { phone @include(if: $show) }
        query Visible($hide: Boolean! = false) { other @skip(if: $hide) }
    ";
    assert_eq!(
        selected(query, json!({}), Some("Hidden")).unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        selected(query, json!({}), Some("Visible")).unwrap(),
        vec!["other"]
    );
    assert_eq!(
        selected(query, json!({"show": true}), Some("Hidden")).unwrap(),
        vec!["phone"]
    );
    assert!(selected(query, json!({}), None).is_err());
    assert!(selected(query, json!({}), Some("Missing")).is_err());
}

#[test]
fn nullable_boolean_requires_a_non_null_default_at_boolean_non_null_location() {
    assert_eq!(
        selected(
            "query($show: Boolean = true) { phone @include(if: $show) }",
            json!({}),
            None
        )
        .unwrap(),
        vec!["phone"]
    );
    for (query, values) in [
        (
            "query($show: Boolean) { phone @include(if: $show) }",
            json!({"show": true}),
        ),
        (
            "query($show: Boolean = null) { phone @include(if: $show) }",
            json!({"show": true}),
        ),
        (
            "query($show: Boolean = true) { phone @include(if: $show) }",
            json!({"show": null}),
        ),
        (
            "query($show: Boolean! = null) { phone @include(if: $show) }",
            json!({"show": true}),
        ),
        (
            "query($show: Boolean! = 1) { phone @include(if: $show) }",
            json!({"show": true}),
        ),
    ] {
        assert!(selected(query, values, None).is_err(), "{query}");
    }
}

#[test]
fn if_argument_reuses_boolean_variable_coercion_without_truthiness() {
    let query = "query($show: Boolean!) { phone @include(if: $show) }";
    for values in [
        json!({}),
        json!({"show": null}),
        json!({"show": "false"}),
        json!({"show": 0}),
        json!({"show": []}),
        json!({"show": {}}),
    ] {
        assert!(selected(query, values.clone(), None).is_err(), "{values}");
    }
    for query in [
        "{ phone @skip(if: null) }",
        "{ phone @skip(if: 1) }",
        "{ phone @skip(if: \"true\") }",
        "{ phone @skip(if: $missing) }",
        "query($flag: Int!){ phone @skip(if: $flag) }",
    ] {
        assert!(
            selected(query, json!({"flag": 1}), None).is_err(),
            "{query}"
        );
    }
}

#[test]
fn malformed_or_repeated_builtin_directives_fail_validation() {
    for query in [
        "{ phone @skip }",
        "{ phone @skip(unless: true) }",
        "{ phone @include(if: true, unknown: false) }",
        "{ phone @skip(if: true, if: false) }",
        "{ phone @skip(if: true) @skip(if: false) }",
        "{ phone @include(if: false) @include(if: true) }",
        "query @skip(if: true) { phone }",
        "{ ...Private } fragment Private on Query @include(if: false) { phone }",
    ] {
        assert!(selected(query, json!({}), None).is_err(), "{query}");
    }
}

#[test]
fn excluded_selections_still_validate_fields_arguments_and_directives() {
    for query in [
        "{ unknown @skip(if: true) }",
        "{ count @skip(if: true) }",
        "{ count(n: \"bad\") @include(if: false) }",
        "{ ... @skip(if: true) { phone @include(if: $undefined) } }",
        "{ phone @skip(if: true) @include(if: \"bad\") }",
        "{ ...Missing @skip(if: true) }",
        "{ ... on Obj @skip(if: true) { phone } }",
        "{ object @skip(if: true) { unknown } }",
        "{ alias: phone @skip(if: true) alias: other }",
        "{ count(n: 1) @skip(if: true) count(n: 2) }",
    ] {
        assert!(selected(query, json!({}), None).is_err(), "{query}");
    }
}

#[test]
fn skipped_fragment_cycles_are_still_rejected() {
    let query = r"
        { ...A @skip(if: true) }
        fragment A on Query { ...B }
        fragment B on Query { ...A @include(if: false) }
    ";
    assert!(matches!(
        selected(query, json!({}), None),
        Err(validation::Error::CycleDetected(_))
    ));
}

#[test]
fn merging_excluded_and_included_occurrences_does_not_leak_child_selections() {
    let query = r"
        { object @skip(if: true) { phone } object @include(if: true) { other } }
    ";
    assert_eq!(
        selected(query, json!({}), None).unwrap(),
        vec!["object", "object.other"]
    );
    let query = r"
        { object @include(if: true) { phone } object @skip(if: true) { other } }
    ";
    assert_eq!(
        selected(query, json!({}), None).unwrap(),
        vec!["object", "object.phone"]
    );
}

#[test]
fn excluded_mutations_are_absent_before_planning_and_execution() {
    assert_eq!(
        selected("mutation { first @skip(if: true) second }", json!({}), None).unwrap(),
        vec!["second"]
    );
    assert!(
        selected(
            "mutation($run: Boolean!) { first @include(if: $run) }",
            json!({"run": false}),
            None
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn mutation_order_uses_the_first_included_occurrence() {
    assert_eq!(
        selected(
            "mutation { second @skip(if: true) first second }",
            json!({}),
            None
        )
        .unwrap(),
        vec!["first", "second"]
    );
}
