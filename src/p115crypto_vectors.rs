    #[test]
    fn match_reference_upload_init_payload() {
        let p = build_upload_init(
            "98765",
            "aBcDeF123456",
            "DA39A3EE5E6B4B0D3255BFEF95601890AFD80709",
            "说明 测试.txt",
            123,
            "U_1_123456",
            "",
            "",
            1766500000,
        );
        assert_eq!(p.sig, "461B95A7180EB0520E7A7DC2D5B6EDF191E0EF9E");
        assert_eq!(p.token, "56f066e85586c98c417218506fd80e8c");
        assert_eq!(p.k_ec, "HQMOgKF43O7OzaN33hKNAHMAAACgpkppjtndz1WuYe1G6hIaHPyBAAEAAAAYF32b");
        assert_eq!(p.plain, "appversion=36.2.28&fileid=DA39A3EE5E6B4B0D3255BFEF95601890AFD80709&filename=%E8%AF%B4%E6%98%8E+%E6%B5%8B%E8%AF%95.txt&filesize=123&sig=461B95A7180EB0520E7A7DC2D5B6EDF191E0EF9E&t=1766500000&target=U_1_123456&token=56f066e85586c98c417218506fd80e8c&topupload=true&userid=98765&userkey=aBcDeF123456");
        assert_eq!(hex_lower(&p.body), "f21faffbdcc764300fa6e316f0eca561aea922c9cb08a20392f4c49b8c15868a61fb469c2f81ea11b4ad1a73bb6e61ade4534cfff2ac98cfebf92af42fcce5be2ad3a96534c9c35225b75252d98996e77e65693cf4e77c53c4ab4370932c337e9d75c38df276fa96ab511583711da05671dcc8b5f9fbc18d7f718faddd2eb10b96e06b6f6b92de4581d3a07bdab32dc83e557db7f6bf85322b3fe6969304f65b9fdcc4afd5a9c63bf68318a1d3d6613056567c1ccad9a517b516cd88a884ab89625451d008b9fe142908f0444b02d271954d8afdd7a0de1b04095f8ef87f4e189862349832f608bf2bc1c989347479400c2aec64d6d89186bc9c4f41abe3860aaa6963ad4e40bf4456d2a038b2d81e7834573a9c6bf03f31112af6b0011645d8ce511b4df31d77dce0efd13bed00705a");
    }

    #[test]
    fn decrypt_reference_response_with_lz4_framework() {
        let cipher = hex_decode("5938c4312ef7bcbd07f1f9e93e8f846ac08a60763e8d87f4899c06154eb8d00662a549fd3c0c697ae0d35960eda08a86");
        let plain = decrypt_upload_response(&cipher).expect("decrypt");
        assert_eq!(String::from_utf8(plain).unwrap(), "{\"state\":true,\"status\":1,\"pickcode\":\"abc\"}");
    }

    fn hex_decode(s: &str) -> Vec<u8> {
        (0..s.len() / 2).map(|i| u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).unwrap()).collect()
    }

    #[test]
    fn match_oss_put_authorization() {
        let auth = oss_put_authorization(
            "AKID123",
            "AKSECRET123",
            "Thu, 24 Dec 2026 10:00:00 GMT",
            "eyJjYWxsYmFja1VybCI6Imh0dHA6Ly9leGFtcGxlLmNvbS9jYiJ9",
            "eyJ4OnVpZCI6IjEyMyJ9",
            "STS.token+abc/def==",
            "fhnfile",
            "files/abc123.jpg",
        );
        assert_eq!(auth, "OSS AKID123:AAIkwYAQiYZw/f8Y6V+NYtvPY4A=");
    }
