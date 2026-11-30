# Dependency review evidence

These records were migrated from `hohsiang-lab/hasura-engine` at commit
`cdb04a423d0ed482416cda3ff66fbb9f331e637e`. They describe the pinned Linux/AMD64
runtime and its original upstream dependency set.

The Rust inventory is a conservative normal/build dependency closure from the
locked upstream workspace, not an exact linked-object SBOM. License texts were
collected from package directories or exact upstream revisions. The original
collection lacks a license text for `partition_eithers 0.1.0` (MIT declared),
and did not find explicit licenses for `ndc-models 0.1.7` and `0.2.12`.
Public source access alone does not establish a redistribution grant.

The Debian inventory records 91 installed binary packages from the original
runtime. Copyright and common-license texts were collected from that image.
The release workflow compares the final image's package inventory with this
record and includes the collected texts. Corresponding-source obligations,
where applicable, are not resolved by the inventory alone.

These files preserve review evidence and its open questions; they do not claim
completed legal review or authorize a deployment. Refresh the evidence when
the locked dependency set or runtime packages change.
