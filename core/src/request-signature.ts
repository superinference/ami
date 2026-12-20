
export interface RequestSignature {
  nonce: string;
  timestamp: number;
  signature: string;
}

/**
 * HMAC hash algorithms this module is willing to sign/verify with. Algorithm
 * agility is intentionally a *closed allowlist*: the algorithm is always chosen
 * by the caller (signer and verifier), NEVER derived from the attacker-controlled
 * {@link RequestSignature} payload — so there is no algorithm-confusion /
 * downgrade surface. An unknown algorithm is a programmer error and throws.
 */
export const SUPPORTED_SIGNATURE_ALGORITHMS = ['sha256', 'sha384', 'sha512'] as const;
export type SignatureAlgorithm = (typeof SUPPORTED_SIGNATURE_ALGORITHMS)[number];

