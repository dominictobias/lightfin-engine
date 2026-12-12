import { entropyToMnemonic, mnemonicToEntropy } from '@scure/bip39'
import { wordlist } from '@scure/bip39/wordlists/english.js'

export type Purpose = 'sign_in' | 'setup' | 'enroll' | 'recover'

type Challenge = { id: string; message: string }

const algorithm = 'ML-DSA-65'
const encoder = new TextEncoder()

// These WebCrypto extensions are available before their DOM typings.
type ModernSubtle = SubtleCrypto & {
  importKey(
    format: 'raw-seed',
    data: Uint8Array<ArrayBuffer>,
    algorithm: string,
    extractable: boolean,
    usages: KeyUsage[],
  ): Promise<CryptoKey>
  exportKey(format: 'raw-public', key: CryptoKey): Promise<ArrayBuffer>
  getPublicKey(key: CryptoKey, usages: KeyUsage[]): Promise<CryptoKey>
}

export function supportsKeyAuth() {
  return (
    window.isSecureContext &&
    typeof (crypto.subtle as ModernSubtle)?.getPublicKey === 'function'
  )
}

function encode(bytes: ArrayBuffer | Uint8Array) {
  return btoa(String.fromCharCode(...new Uint8Array(bytes)))
    .replaceAll('+', '-')
    .replaceAll('/', '_')
    .replace(/=+$/, '')
}

function decode(code: string) {
  if (!/^[A-Za-z0-9_-]{43}$/.test(code))
    throw new Error('Enter a valid recovery code.')
  const bytes = Uint8Array.from(
    atob(code.replaceAll('-', '+').replaceAll('_', '/')),
    character => character.charCodeAt(0),
  )
  if (encode(bytes) !== code) throw new Error('Enter a valid recovery code.')
  return bytes
}

export function newCredentials() {
  const phrase = crypto.getRandomValues(new Uint8Array(32))
  try {
    return {
      words: entropyToMnemonic(phrase, wordlist).split(' '),
      recovery: Array.from({ length: 3 }, () => {
        const seed = crypto.getRandomValues(new Uint8Array(32))
        try {
          return encode(seed)
        } finally {
          seed.fill(0)
        }
      }),
    }
  } finally {
    phrase.fill(0)
  }
}

export function wordsToSeed(phrase: string) {
  const words = phrase.trim().toLowerCase().split(/\s+/)
  if (words.length === 24) {
    try {
      return Uint8Array.from(mnemonicToEntropy(words.join(' '), wordlist))
    } catch {
      // Keep the error independent of the phrase contents.
    }
  }
  throw new Error(
    'Enter the 24 words of your Lightfin sign-in phrase in order.',
  )
}

async function importSeed(seed: Uint8Array<ArrayBuffer>) {
  const subtle = crypto.subtle as ModernSubtle
  try {
    return await subtle.importKey('raw-seed', seed, algorithm, false, ['sign'])
  } catch {
    throw new Error(
      'This browser could not import an ML-DSA-65 key. Use a supported browser.',
    )
  } finally {
    seed.fill(0)
  }
}

async function publicKey(key: CryptoKey) {
  const subtle = crypto.subtle as ModernSubtle
  return encode(
    await subtle.exportKey(
      'raw-public',
      await subtle.getPublicKey(key, ['verify']),
    ),
  )
}

async function sign(key: CryptoKey, message: string) {
  return encode(
    await crypto.subtle.sign(algorithm, key, encoder.encode(message)),
  )
}

async function post(path: string, payload: unknown) {
  const response = await fetch(`/api/auth/${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
    cache: 'no-store',
    signal: AbortSignal.timeout(10_000),
  })
  if (!response.ok) {
    const body = await response.json().catch(() => null)
    throw new Error(
      body?.error ?? `Lightfin sign-in returned HTTP ${response.status}.`,
    )
  }
  return response
}

export async function finishSignIn(
  purpose: Purpose,
  account: string,
  credential: string,
  replacement?: ReturnType<typeof newCredentials>,
) {
  const existing =
    purpose === 'sign_in'
      ? await importSeed(wordsToSeed(credential))
      : purpose === 'recover'
        ? await importSeed(decode(credential))
        : undefined
  const signIn =
    replacement && (await importSeed(wordsToSeed(replacement.words.join(' '))))
  const recovery =
    replacement &&
    (await Promise.all(
      replacement.recovery.map(code => importSeed(decode(code))),
    ))
  const challenge: Challenge = await (
    await post('challenge', { account, purpose })
  ).json()
  const expected = `Lightfin admin login v1\n${location.origin}\n${purpose}\n${account}\n${challenge.id}`
  if (challenge.message !== expected)
    throw new Error('Sign-in challenge does not match this dashboard.')
  if (signIn && recovery) {
    const keys = {
      sign_in: await publicKey(signIn),
      recovery: await Promise.all(recovery.map(publicKey)),
    }
    const message = `${expected}\n${keys.sign_in}\n${keys.recovery.join('\n')}`
    await post('complete', {
      id: challenge.id,
      invitation: purpose === 'enroll' ? credential : undefined,
      setup_code: purpose === 'setup' ? credential : undefined,
      signature: existing && (await sign(existing, message)),
      replacement: {
        keys,
        sign_in_proof: await sign(signIn, message),
        recovery_proofs: await Promise.all(
          recovery.map(key => sign(key, message)),
        ),
      },
    })
  } else if (existing) {
    await post('complete', {
      id: challenge.id,
      signature: await sign(existing, expected),
    })
  }
}

export async function signOut() {
  await post('logout', {})
}
