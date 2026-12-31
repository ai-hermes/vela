// v2 §7.3.1 exact UTF-8 bytes, with no final newline.
export const EMPTY_CONFIG = {
  bytes: "{}",
  digest: "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
};
export const PROMPT_CONFIG = {
  bytes: '{"prompt":"你好","skills":[{"image":"registry.example/ns/skill@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","name":"demo"}]}',
  digest: "sha256:38c4b5485e6c13db1a1bc9a91d4fc814bdd002a47f59685ff028d8d991575d03",
};
