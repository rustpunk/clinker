// Independently reproduce the public wire contract, including the domain
// separator. Freeze only the package version for the cross-release fixture.
pub fn check<T: serde::Serialize>(
    manifest: &mut T,
    engine: impl Fn(&mut T) -> &mut String,
    domain: &[u8],
    rows: Option<&[u8]>,
    seal: [u8; 32],
    expected: &str,
) {
    let digest = |value: &T| {
        let mut hash = blake3::Hasher::new();
        hash.update(domain);
        hash.update(&serde_json::to_vec(value).unwrap());
        if let Some(rows) = rows {
            hash.update(b"\0");
            hash.update(rows);
        }
        hash.finalize()
    };
    assert_eq!(digest(manifest).as_bytes(), &seal);
    let version = std::mem::replace(engine(manifest), "fixture".into());
    let actual = digest(manifest);
    *engine(manifest) = version;
    assert_eq!(actual.to_hex().as_str(), expected);
}
