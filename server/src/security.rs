use argon2::{
    password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
    Argon2,
};
use rand::{rngs::OsRng, Rng, RngCore};
use vox_shared::{ROOM_CODE_ALPHABET, ROOM_CODE_LEN, ROOM_KEY_LEN};

pub fn generate_room_code() -> String {
    let mut rng = OsRng;
    (0..ROOM_CODE_LEN)
        .map(|_| {
            let idx = rng.gen_range(0..ROOM_CODE_ALPHABET.len());
            ROOM_CODE_ALPHABET[idx] as char
        })
        .collect()
}

pub fn generate_session_id() -> u64 {
    let mut id = OsRng.next_u64();
    if id == 0 {
        id = 1;
    }
    id
}

pub fn generate_room_key() -> [u8; ROOM_KEY_LEN] {
    let mut key = [0u8; ROOM_KEY_LEN];
    OsRng.fill_bytes(&mut key);
    key
}

pub fn hash_password(password: &str) -> Result<String, argon2::password_hash::Error> {
    let salt = SaltString::generate(&mut OsRng);
    let hash = Argon2::default().hash_password(password.as_bytes(), &salt)?;
    Ok(hash.to_string())
}

pub fn verify_password(password: &str, hash: &str) -> bool {
    let Ok(parsed) = PasswordHash::new(hash) else {
        return false;
    };
    Argon2::default()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_code_format_is_valid() {
        let code = generate_room_code();
        assert_eq!(code.len(), ROOM_CODE_LEN);
        assert!(code.bytes().all(|b| ROOM_CODE_ALPHABET.contains(&b)));
    }

    #[test]
    fn password_hash_and_verify() {
        let hash = hash_password("secret-123").unwrap();
        assert!(verify_password("secret-123", &hash));
        assert!(!verify_password("wrong", &hash));
    }
}
