//! The FIPS module that the `fips` feature builds librdkafka against.

#![cfg(feature = "fips")]

use std::ffi::CStr;

/// The module reports approved mode only when it was built as the FIPS module and its power-on
/// self-tests and integrity test passed when the process loaded it.
#[test]
fn runs_the_fips_module_in_approved_mode() {
    assert_eq!(unsafe { aws_lc_fips_sys::FIPS_mode() }, 1);
}

/// Every known-answer test of the module passes when it is asked to run them all.
#[test]
fn passes_every_self_test_of_the_fips_module() {
    assert_eq!(unsafe { aws_lc_fips_sys::BORINGSSL_self_test() }, 1);
}

/// The module names itself AWS-LC's FIPS module.
#[test]
fn reports_the_fips_module_version() {
    let version = unsafe { CStr::from_ptr(aws_lc_fips_sys::awslc_version_string()) };
    let version = version
        .to_str()
        .expect("the module's version string is ASCII");
    assert!(
        version.starts_with("AWS-LC FIPS "),
        "unexpected module version {version:?}"
    );
}
