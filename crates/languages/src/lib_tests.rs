use std::path::Path;

use crate::{language_by_filename, load_language, SUPPORTED_LANGUAGES};

/// Validate that every supported language can be loaded successfully.
/// This catches invalid node types, syntax errors, and other issues in .scm query files
/// (highlights, indents, identifiers) that would otherwise only surface at runtime.
#[test]
fn all_supported_languages_load_successfully() {
    let failures: Vec<_> = SUPPORTED_LANGUAGES
        .iter()
        .filter(|lang| load_language(lang).is_none())
        .collect();

    assert!(
        failures.is_empty(),
        "The following languages failed to load:\n{}",
        failures
            .iter()
            .map(|lang| format!("  - {lang}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

/// Modern C++ codebases (Boost, Qt, etc.) use `.hpp` (and less often
/// `.hxx` / `.h++`) for headers to distinguish them from plain C.
/// Make sure each variant resolves to the C++ language.
#[test]
fn cpp_header_extensions_resolve_to_cpp() {
    for name in ["foo.hpp", "foo.hxx", "foo.h++"] {
        let language = language_by_filename(Path::new(name))
            .unwrap_or_else(|| panic!("`{name}` should resolve to a language"));
        assert_eq!(language.display_name, "C++", "{name} should map to C++");
    }
}
