# Provision workload signing keys

Run the generator on a trusted Linux provisioning host with Go 1.24 or later. Use a new directory outside the source tree.

```sh
go run ./deploy/identity -out /secure/lamp-identity
```

Deliver `jwks.json` to each service listed below. Set `LAMP_IDENTITY_JWKS_FILE` to its readable local path on each host. Use the deployment secret manager to inject the two variables in the matching role file into each process. For a projected volume, use the matching private `<role>.json` file instead and set `LAMP_<ROLE>_SIGNING_KEY_FILE`. Never inject both sources.

| Binary | Private env file |
| --- | --- |
| lamp-gateway | gateway.env |
| lamp-runtime | runtime.env |
| lamp-computerd | computerd.env |
| lamp-realtime | realtime.env |
| lamp-scheduler | scheduler.env |
| lamp-evolved | evolved.env |

When `scheduler.media_runtime_url` is configured, the scheduler signs polling requests for the runtime audience with its own key.

Gateway signs evolution management requests for the `spiffe://lamp/svc/evolved` audience. The private control listener on lamp-evolved verifies the Gateway issuer and the Evolved audience before processing the scoped request.

The private files contain independent Ed25519 seeds. Replicas of the same role can share that role's credentials. Give Computerd the private Runtime origin through `LAMP_RUNTIME_URL` to validate active agent leases. Gateway and Realtime also use the same `LAMP_CALL_SIGNING_KEY` for call and desktop tickets.

Each generated key has its own key ID. To rotate one role, generate fresh keys in a new directory, add that role's new public entry to the existing JWKS, then deploy the expanded JWKS and restart the verifiers. Switch the signer's key ID and seed after verifiers trust the new key. Remove the prior public entry after credentials issued by the old key have expired. Reload public keys through a service restart.
