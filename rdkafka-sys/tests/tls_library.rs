//! The TLS library librdkafka itself was built against, from the security debug line it logs
//! when it sets up SSL for a new client.

#![cfg(any(feature = "aws-lc", feature = "fips"))]

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::sync::Mutex;

use rdkafka_sys::{
    rd_kafka_conf_new, rd_kafka_conf_res_t, rd_kafka_conf_set, rd_kafka_conf_set_log_cb,
    rd_kafka_conf_t, rd_kafka_destroy, rd_kafka_new, rd_kafka_t, rd_kafka_type_t,
};

/// Every line librdkafka logged under its `OPENSSL` facility.
static OPENSSL_LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// librdkafka calls this from the thread that logs, so a line logged while `rd_kafka_new` sets up
/// SSL arrives before `rd_kafka_new` returns.
unsafe extern "C" fn keep_openssl_lines(
    _client: *const rd_kafka_t,
    _level: c_int,
    facility: *const c_char,
    line: *const c_char,
) {
    if unsafe { CStr::from_ptr(facility) }.to_bytes() == b"OPENSSL" {
        let line = unsafe { CStr::from_ptr(line) }
            .to_string_lossy()
            .into_owned();
        OPENSSL_LINES
            .lock()
            .expect("no thread panics while holding the lines")
            .push(line);
    }
}

fn set(conf: *mut rd_kafka_conf_t, name: &str, value: &str) {
    let name = CString::new(name).expect("a property name has no NUL byte");
    let value = CString::new(value).expect("a property value has no NUL byte");
    let mut error = [0 as c_char; 512];
    let result = unsafe {
        rd_kafka_conf_set(
            conf,
            name.as_ptr(),
            value.as_ptr(),
            error.as_mut_ptr(),
            error.len(),
        )
    };
    let error = unsafe { CStr::from_ptr(error.as_ptr()) };
    assert_eq!(
        result,
        rd_kafka_conf_res_t::RD_KAFKA_CONF_OK,
        "librdkafka refused {name:?}: {error:?}"
    );
}

/// What librdkafka logs before the TLS library's name, after its thread tag:
/// `[thrd:app]: Using statically linked OpenSSL version AWS-LC FIPS 4.2.0 (0x1010107f, …)`.
const LIBRARY_PREFIX: &str = "OpenSSL version ";

/// The TLS library librdkafka names when it sets up SSL for a new producer: the text its
/// `OpenSSL_version(OPENSSL_VERSION)` returns, such as `AWS-LC FIPS 4.2.0`.
fn tls_library() -> String {
    let conf = unsafe { rd_kafka_conf_new() };
    set(conf, "bootstrap.servers", "localhost:1");
    set(conf, "security.protocol", "ssl");
    set(conf, "debug", "security");
    unsafe { rd_kafka_conf_set_log_cb(conf, Some(keep_openssl_lines)) };
    let mut error = [0 as c_char; 512];
    // rd_kafka_new takes the configuration, whether or not it creates the client.
    let client = unsafe {
        rd_kafka_new(
            rd_kafka_type_t::RD_KAFKA_PRODUCER,
            conf,
            error.as_mut_ptr(),
            error.len(),
        )
    };
    assert!(
        !client.is_null(),
        "librdkafka created no SSL producer: {:?}",
        unsafe { CStr::from_ptr(error.as_ptr()) }
    );
    unsafe { rd_kafka_destroy(client) };
    let lines = OPENSSL_LINES
        .lock()
        .expect("no thread panics while holding the lines");
    let named = lines.iter().find_map(|line| {
        let (_, rest) = line.split_once(LIBRARY_PREFIX)?;
        let (library, _) = rest.split_once(" (")?;
        Some(library.to_owned())
    });
    named.unwrap_or_else(|| panic!("librdkafka named no TLS library; it logged {lines:?}"))
}

#[cfg(feature = "fips")]
#[test]
fn builds_librdkafka_on_the_fips_module() {
    let library = tls_library();
    assert!(
        library.starts_with("AWS-LC FIPS "),
        "librdkafka uses {library:?}"
    );
}

#[cfg(all(feature = "aws-lc", not(feature = "fips")))]
#[test]
fn builds_librdkafka_on_the_ordinary_aws_lc_module() {
    let library = tls_library();
    assert!(
        library.starts_with("AWS-LC ") && !library.starts_with("AWS-LC FIPS "),
        "librdkafka uses {library:?}"
    );
}
