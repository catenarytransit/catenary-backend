fn main() {
    println!("cargo:rerun-if-env-changed=DEP_CATENARY_OSR_BRIDGE_LIB_DIR");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        let dir = std::env::var("DEP_CATENARY_OSR_BRIDGE_LIB_DIR")
            .expect("osr-ffi did not publish its native library directory");
        println!("cargo:rustc-link-arg=-Wl,-rpath,{dir}");
    }
}
