use std::collections::HashSet;
use std::sync::LazyLock;

use super::NonNullGraphqlVariablesValidation;
use super::error::{Error, Result};
use super::input::source::{LocationType, ValueSource};
use super::variables::Variables;
use crate::ast::common as ast;
use crate::ast::executable::Directive;
use crate::ast::spanning::Spanning;
use crate::mk_name;
use crate::normalized_ast::{SimpleValue, Value};
use crate::schema;

static IF_TYPE: LazyLock<ast::Type> = LazyLock::new(|| ast::Type {
    base: ast::BaseType::Named(ast::TypeName(mk_name!("Boolean"))),
    nullable: false,
});

/// Validate every conditional directive, even if another condition has already
/// excluded the selection. Other directives retain their existing handling.
pub(super) fn included<'q, 's, S: schema::SchemaContext, NSGet: schema::NamespacedGetter<S>>(
    namespaced_getter: &NSGet,
    schema: &'s schema::Schema<S>,
    variables: &Variables<'q, 's, S>,
    directives: &[Spanning<Directive>],
) -> Result<bool>
where
    's: 'q,
{
    let mut seen = HashSet::new();
    let mut included = true;
    for directive in directives {
        let directive = &directive.item;
        let name = &directive.name.item;
        let skip = match name.as_str() {
            "skip" => true,
            "include" => false,
            _ => continue,
        };
        let invalid = |reason| Error::InvalidConditionalDirective {
            directive_name: name.clone(),
            reason,
        };
        if !seen.insert(name) {
            return Err(invalid("directive must not be repeated at this location"));
        }
        let arguments = directive
            .arguments
            .as_ref()
            .ok_or_else(|| invalid("required Boolean! argument 'if' is missing"))?;
        let mut condition = None;
        for argument in &arguments.item {
            let argument = &argument.item;
            if argument.key.item.as_str() != "if" {
                return Err(invalid("only argument 'if' is supported"));
            }
            if condition.replace(&argument.value.item).is_some() {
                return Err(invalid("argument 'if' must not be repeated"));
            }
        }
        let condition =
            condition.ok_or_else(|| invalid("required Boolean! argument 'if' is missing"))?;
        let value = condition.get_boolean(
            schema,
            namespaced_getter,
            variables,
            &LocationType::Argument {
                type_: &IF_TYPE,
                default_value: None,
            },
            &NonNullGraphqlVariablesValidation::Validate,
        )?;
        let flag = match value {
            Value::SimpleValue(SimpleValue::Boolean(flag)) => flag,
            Value::SimpleValue(SimpleValue::Null) => {
                return Err(Error::UnexpectedNull {
                    expected_type: IF_TYPE.clone(),
                });
            }
            _ => return Err(invalid("argument 'if' must resolve to a Boolean")),
        };
        included &= if skip { !flag } else { flag };
    }
    Ok(included)
}

pub(super) fn reject_non_selection_location(directives: &[Spanning<Directive>]) -> Result<()> {
    for directive in directives {
        let name = &directive.item.name.item;
        if matches!(name.as_str(), "skip" | "include") {
            return Err(Error::InvalidConditionalDirective {
                directive_name: name.clone(),
                reason: "allowed only on fields, fragment spreads, and inline fragments",
            });
        }
    }
    Ok(())
}
