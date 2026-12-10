// With `fips` too, librdkafka runs on the FIPS module, and naming aws-lc-sys here would link the
// ordinary module beside it.
#[cfg(all(feature = "aws-lc", not(feature = "fips")))]
#[test]
fn initializes_aws_lc_ssl() {
    unsafe {
        let context = aws_lc_sys::SSL_CTX_new(aws_lc_sys::TLS_method());
        assert!(!context.is_null());
        aws_lc_sys::SSL_CTX_free(context);
    }
}
