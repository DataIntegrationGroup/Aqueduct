# Changelog

## [0.6.0](https://github.com/DataIntegrationGroup/Aqueduct/compare/Aqueduct-v0.5.0...Aqueduct-v0.6.0) (2026-12-23)


### Features

* **deploy:** make the Cloud Run service public and update 20_frost.sh so re-runs keep it public ([#81](https://github.com/DataIntegrationGroup/Aqueduct/issues/81)) ([378f6ac](https://github.com/DataIntegrationGroup/Aqueduct/commit/378f6accf054d5e4bacf4d7e603e7ce6f8a04bcc))
* **deploy:** open the new FROST server to public requests for DIE integration testing ([#79](https://github.com/DataIntegrationGroup/Aqueduct/issues/79)) ([83a4298](https://github.com/DataIntegrationGroup/Aqueduct/commit/83a429826947199f21c20f4435da3846a8327b92))
* **pvacd_metermanager:** dlt pipeline for pvacd manual raw ingestion ([#82](https://github.com/DataIntegrationGroup/Aqueduct/issues/82)) ([9c36af2](https://github.com/DataIntegrationGroup/Aqueduct/commit/9c36af2186ca44b6f275a5010bd87eb748867b73))
* **pvacd_metermanager:** pvacd manual canonical model adapter ([#83](https://github.com/DataIntegrationGroup/Aqueduct/issues/83)) ([2f80b25](https://github.com/DataIntegrationGroup/Aqueduct/commit/2f80b253f4e3de85baad5fe2838e59e9e89dad1b))

## [0.5.0](https://github.com/DataIntegrationGroup/Aqueduct/compare/Aqueduct-v0.4.0...Aqueduct-v0.5.0) (2026-11-18)


### Features

* **bernco_manual:** bernco ArcREST backfill implementation ([#65](https://github.com/DataIntegrationGroup/Aqueduct/issues/65)) ([4755b08](https://github.com/DataIntegrationGroup/Aqueduct/commit/4755b081a33480dea7966e610ee21393ac54c4b0))
* **bernco_manual:** bernco ArcREST canonical model adapter ([#59](https://github.com/DataIntegrationGroup/Aqueduct/issues/59)) ([ab6982d](https://github.com/DataIntegrationGroup/Aqueduct/commit/ab6982d8b50cc60e818b2db70dc7d949af58eb92))
* **bernco_manual:** deploy BernCo ArcREST pipeline to Dagster+ and run backfill and set schedule(ST2DAT-226) ([#70](https://github.com/DataIntegrationGroup/Aqueduct/issues/70)) ([f5b2c06](https://github.com/DataIntegrationGroup/Aqueduct/commit/f5b2c06b422b0449f0db4e3c800c823b82299168))
* **bernco_manual:** wire BernCo ArcREST end to end pipeline with FROST load ([#61](https://github.com/DataIntegrationGroup/Aqueduct/issues/61)) ([bbf5920](https://github.com/DataIntegrationGroup/Aqueduct/commit/bbf592014252c564987807a3688f3e9488564449))
* **city_of_roswell_GCSBucket:** dlt pipeline for CityOfRoswell raw ingestion ([#71](https://github.com/DataIntegrationGroup/Aqueduct/issues/71)) ([06528fd](https://github.com/DataIntegrationGroup/Aqueduct/commit/06528fdf3cfb6c42bdd2a1ba8d7346163ed25502))
* **deploy:** update loader frost_auth.py and its tests to use the writer login ([#77](https://github.com/DataIntegrationGroup/Aqueduct/issues/77)) ([4bab6fa](https://github.com/DataIntegrationGroup/Aqueduct/commit/4bab6fa6ccfe52602c286dc709ed260e0af40104))
* **ebid:** dlt pipeline for (EBID OneRain) raw ingestion (ST2DAT-136) ([#78](https://github.com/DataIntegrationGroup/Aqueduct/issues/78)) ([057e9c4](https://github.com/DataIntegrationGroup/Aqueduct/commit/057e9c4388a12df36b46750f8bcb76735266aa63))
* **ebwpc_ckan:** add EBWPC CKAN canonical model adapter and transform (ST2DAT-155) ([#74](https://github.com/DataIntegrationGroup/Aqueduct/issues/74)) ([2e473aa](https://github.com/DataIntegrationGroup/Aqueduct/commit/2e473aaee2f66c1eb07ebca9754f25cc6647df61))
* **ebwpc_ckan:** dlt pipeline for EBWPC CKAN raw ingestion (ST2DAT-154) ([#72](https://github.com/DataIntegrationGroup/Aqueduct/issues/72)) ([32159a5](https://github.com/DataIntegrationGroup/Aqueduct/commit/32159a5c3d9a14ecd18a71bd37f581352f8057da))


### Bug Fixes

* **bernco_hydrovu:** add missing Carlito Springs Well to location_ids allowlist(ST2DAT-134) ([#62](https://github.com/DataIntegrationGroup/Aqueduct/issues/62)) ([aa5a064](https://github.com/DataIntegrationGroup/Aqueduct/commit/aa5a064188c629bc6130cdb3bf6e606cc640e447))
* **shared:** log malformed parquet filenames once per backfill run, not once per chunk(ST2DAT-248) ([#64](https://github.com/DataIntegrationGroup/Aqueduct/issues/64)) ([ea4582c](https://github.com/DataIntegrationGroup/Aqueduct/commit/ea4582ca3346b126f56c26c7fc9e7bc620dbc258))


### Documentation

* **city_of_roswell_GCSBucket:** document CityOfRoswell source schema ([#69](https://github.com/DataIntegrationGroup/Aqueduct/issues/69)) ([6bac0b1](https://github.com/DataIntegrationGroup/Aqueduct/commit/6bac0b126688d1619d59b4a21da8d71ad5566ff2))
* **ckan:** research ingest approach for CKAN Water Data Catalog sources (ST2DAT-250) ([#67](https://github.com/DataIntegrationGroup/Aqueduct/issues/67)) ([443d469](https://github.com/DataIntegrationGroup/Aqueduct/commit/443d4690eacf284d6717e9e067bf5cfaa9a7c857))
* cleanup/trim doc strings and file to file references (ST2DAT-249) ([#66](https://github.com/DataIntegrationGroup/Aqueduct/issues/66)) ([ccae0b4](https://github.com/DataIntegrationGroup/Aqueduct/commit/ccae0b497b5a298eb6ffc7433173d0dd28828183))
* **ebwpc_ckan:** document EBWPC source schema (ST2DAT-153) ([#68](https://github.com/DataIntegrationGroup/Aqueduct/issues/68)) ([f68fc41](https://github.com/DataIntegrationGroup/Aqueduct/commit/f68fc41794d49c48c628a46709c805ee7f50bf2e))
* **pvacd_metermanager:** document PVACD source schema ([#76](https://github.com/DataIntegrationGroup/Aqueduct/issues/76)) ([38bb555](https://github.com/DataIntegrationGroup/Aqueduct/commit/38bb5555d4eab6e41a88a068ae7b5f4e8f1f5d08))

## [0.4.0](https://github.com/DataIntegrationGroup/Aqueduct/compare/Aqueduct-v0.3.0...Aqueduct-v0.4.0) (2026-09-22)


### ⚠ BREAKING CHANGES

* rename hydrovu source to pvacd_hydrovu for multi-tenant layout (ST2DAT-241) ([#47](https://github.com/DataIntegrationGroup/Aqueduct/issues/47))

### Features

* **bernco_hydrovu:** add backfill support, harden HydroVu rate-limit handling ([#58](https://github.com/DataIntegrationGroup/Aqueduct/issues/58)) ([fa81e80](https://github.com/DataIntegrationGroup/Aqueduct/commit/fa81e80227056f7cf77fdd0e61314b9b9392cc33))
* **bernco_hydrovu:** bernCo HydroVu canonical model adapter (ST2DAT-131) ([#53](https://github.com/DataIntegrationGroup/Aqueduct/issues/53)) ([5b4bbe7](https://github.com/DataIntegrationGroup/Aqueduct/commit/5b4bbe7dad95a5c9ed60b9052f4946c774a892cb))
* **bernco_hydrovu:** dlt pipeline for BernCo HydroVu raw ingestion (ST2DAT-130) ([#50](https://github.com/DataIntegrationGroup/Aqueduct/issues/50)) ([ca94563](https://github.com/DataIntegrationGroup/Aqueduct/commit/ca94563932771af21848ec192ca520d4d3def123))
* **bernco_hydrovu:** expand location_ids to all 34 DTW locations and QC validate FROST load (ST2DAT-133) ([#57](https://github.com/DataIntegrationGroup/Aqueduct/issues/57)) ([22d349e](https://github.com/DataIntegrationGroup/Aqueduct/commit/22d349e9209cc5ae86062f550d8ed75b5b54d8f0))
* **bernco_hydrovu:** wire BernCo HydroVu end-to-end pipeline with FROST load (ST2DAT-132) ([#56](https://github.com/DataIntegrationGroup/Aqueduct/issues/56)) ([6f38dd0](https://github.com/DataIntegrationGroup/Aqueduct/commit/6f38dd0040b2582901e347679072a1050108bff4))
* **bernco_manual:** dlt pipeline for BernCo ArcREST raw ingestion ([#55](https://github.com/DataIntegrationGroup/Aqueduct/issues/55)) ([885fd80](https://github.com/DataIntegrationGroup/Aqueduct/commit/885fd80e3cc781143d2fb0178328722ab8e4244e))
* **cabq:** cabq backfill implementation ([#48](https://github.com/DataIntegrationGroup/Aqueduct/issues/48)) ([9aa6e15](https://github.com/DataIntegrationGroup/Aqueduct/commit/9aa6e15c574861c253cd26a3426de40edce4360c))


### Bug Fixes

* also grant roles/storage.legacyBucketReader on storage buckets (ST2DAT-244) ([#49](https://github.com/DataIntegrationGroup/Aqueduct/issues/49)) ([d909f8d](https://github.com/DataIntegrationGroup/Aqueduct/commit/d909f8d9edd07f1e3ee1923bf7003a6afbe1220f))
* **gcs:** log and surface malformed parquet filenames instead of silently dropping them(ST2DAT-116) ([#52](https://github.com/DataIntegrationGroup/Aqueduct/issues/52)) ([7cd3b4f](https://github.com/DataIntegrationGroup/Aqueduct/commit/7cd3b4fde207f2d504fefacf7ced01d22705ff96))


### Documentation

* **bernco_hydrovu:** add location survey and historical backfill rate budget(ST2DAT-243) ([#54](https://github.com/DataIntegrationGroup/Aqueduct/issues/54)) ([4cc8361](https://github.com/DataIntegrationGroup/Aqueduct/commit/4cc83610522742d63dcfaaf982fec518687479c2))
* **bernco-manual:** document BernCo ArcREST source schema ([#51](https://github.com/DataIntegrationGroup/Aqueduct/issues/51)) ([43584a5](https://github.com/DataIntegrationGroup/Aqueduct/commit/43584a52b827bcb23f5a883ff4c37c5a6e0e244a))
* document BernCo HydroVu source schema (ST2DAT-129) ([#46](https://github.com/DataIntegrationGroup/Aqueduct/issues/46)) ([afd8391](https://github.com/DataIntegrationGroup/Aqueduct/commit/afd8391faf1597fb05ad259da324c2af21887f6c))
* document EBID source mapping (ST2DAT-135) ([#44](https://github.com/DataIntegrationGroup/Aqueduct/issues/44)) ([500b288](https://github.com/DataIntegrationGroup/Aqueduct/commit/500b28807ee9b5fdcc802c37ab906cb701b9005d))


### Code Refactoring

* rename hydrovu source to pvacd_hydrovu for multi-tenant layout (ST2DAT-241) ([#47](https://github.com/DataIntegrationGroup/Aqueduct/issues/47)) ([f590f70](https://github.com/DataIntegrationGroup/Aqueduct/commit/f590f70a28bf5e21ffc8d2e767c56043586911d6))

## [0.3.0](https://github.com/DataIntegrationGroup/Aqueduct/compare/Aqueduct-v0.2.0...Aqueduct-v0.3.0) (2026-08-19)


### Features

* backfill add per source refetch job factory(ST2DAT-202) ([#34](https://github.com/DataIntegrationGroup/Aqueduct/issues/34)) ([90b771b](https://github.com/DataIntegrationGroup/Aqueduct/commit/90b771b8eeb4e07607892e3f5deb2edf4adc4938))
* backfill add typed run config with dry-run default(ST2DAT-207) ([#36](https://github.com/DataIntegrationGroup/Aqueduct/issues/36)) ([5c4594d](https://github.com/DataIntegrationGroup/Aqueduct/commit/5c4594d086f087be5f61e24b42ed546355cb8718))
* **cabq:** cabq canonical model adapter ([#37](https://github.com/DataIntegrationGroup/Aqueduct/issues/37)) ([9197906](https://github.com/DataIntegrationGroup/Aqueduct/commit/91979062c0d21a3168a20cac0ce43aa6b97a66d3))
* **cabq:** dlt pipeline for cabq raw ingestion ([#35](https://github.com/DataIntegrationGroup/Aqueduct/issues/35)) ([2c65673](https://github.com/DataIntegrationGroup/Aqueduct/commit/2c656735497725ea0cbaaebd8ca2c816d7ef25dc))
* **cabq:** wire CABQ end to end pipeline with FROST load ([#41](https://github.com/DataIntegrationGroup/Aqueduct/issues/41)) ([b7173f7](https://github.com/DataIntegrationGroup/Aqueduct/commit/b7173f74e42a960c80b2cc1dc09dcaab4ac7ea4a))
* connect Dagster+ to GCS and the production FROST server (ST2DAT-178, ST2DAT-179) ([#40](https://github.com/DataIntegrationGroup/Aqueduct/issues/40)) ([f816566](https://github.com/DataIntegrationGroup/Aqueduct/commit/f81656646f95b6e011305e387073f3131f5e420f))


### Bug Fixes

* transform watermark ignores per-record adapter failures (ST2DAT-220) ([#38](https://github.com/DataIntegrationGroup/Aqueduct/issues/38)) ([d8486ee](https://github.com/DataIntegrationGroup/Aqueduct/commit/d8486ee1b8d2f275e5a43d5f9010345d05ac91e7))


### Documentation

* add production bucket to Dagster+ (ST2DAT-230) ([#42](https://github.com/DataIntegrationGroup/Aqueduct/issues/42)) ([4788dc8](https://github.com/DataIntegrationGroup/Aqueduct/commit/4788dc8c870eeff7e04ea2444ed80e6c2780c32f))
* broad code review before continuing migration ([#22](https://github.com/DataIntegrationGroup/Aqueduct/issues/22)) ([0a012a6](https://github.com/DataIntegrationGroup/Aqueduct/commit/0a012a63df46b8ac4178206e38155e7c71df16f8))
* **cabq:** document cabq source schema ([#31](https://github.com/DataIntegrationGroup/Aqueduct/issues/31)) ([bf9f441](https://github.com/DataIntegrationGroup/Aqueduct/commit/bf9f44122c1b9035997b331fdd52e2d7ef2da3c9))

## [0.2.0](https://github.com/DataIntegrationGroup/Aqueduct/compare/Aqueduct-v0.1.0...Aqueduct-v0.2.0) (2026-07-21)


### ⚠ BREAKING CHANGES

* move-credentials-to-adc-and-secret-manager-no-env-vars-or-keyfiles ([#15](https://github.com/DataIntegrationGroup/Aqueduct/issues/15))

### Features

* **frost:** persist FROST watermarks to GCS (ST2DAT-118) ([#17](https://github.com/DataIntegrationGroup/Aqueduct/issues/17)) ([9244e43](https://github.com/DataIntegrationGroup/Aqueduct/commit/9244e43a2fb6b74c45be9ae2da860698b25c41a4))


### Bug Fixes

* add missing comma in release-please-config.json ([#19](https://github.com/DataIntegrationGroup/Aqueduct/issues/19)) ([9989584](https://github.com/DataIntegrationGroup/Aqueduct/commit/9989584e9ea7b1281ed25d41e45264448ef47a3d))
* correct canonical model contract in HydroVu adapter(ST2DAT-197) ([#27](https://github.com/DataIntegrationGroup/Aqueduct/issues/27)) ([5224c00](https://github.com/DataIntegrationGroup/Aqueduct/commit/5224c00aae7fb9a840388d068f42ac17e6a63774))
* downgrade major changes before v1 ([#18](https://github.com/DataIntegrationGroup/Aqueduct/issues/18)) ([5415aef](https://github.com/DataIntegrationGroup/Aqueduct/commit/5415aefb18d17f48d7a9f4c92b8b608470650f94))
* **frost:** add request timeout and retry coverage to FROST API calls (ST2DAT-119) ([#20](https://github.com/DataIntegrationGroup/Aqueduct/issues/20)) ([5e5b2c2](https://github.com/DataIntegrationGroup/Aqueduct/commit/5e5b2c2f1816ef9d22cb1b0d7b9717214bc5a404))
* **hydrovu:** add date-partitioned GCS layout(ST2DAT-113) ([#12](https://github.com/DataIntegrationGroup/Aqueduct/issues/12)) ([45d043b](https://github.com/DataIntegrationGroup/Aqueduct/commit/45d043bfadc9c17916fbd4d49b97749e289830ec))
* **hydrovu:** fix silent error swallowing in fetch location data (ST2DAT-114) ([#16](https://github.com/DataIntegrationGroup/Aqueduct/issues/16)) ([24b4fc6](https://github.com/DataIntegrationGroup/Aqueduct/commit/24b4fc6d6b3f87647eccf050b0b2b690e17bcb64))
* **hydrovu:** move PVACD location IDs from code to config(ST2DAT-120) ([#14](https://github.com/DataIntegrationGroup/Aqueduct/issues/14)) ([94f6878](https://github.com/DataIntegrationGroup/Aqueduct/commit/94f68782fd6af44953079c9569e590e9398fa8c6))
* **hydrovu:** replace global cursor with per-location cursor (ST2DAT-115) ([#13](https://github.com/DataIntegrationGroup/Aqueduct/issues/13)) ([65960ea](https://github.com/DataIntegrationGroup/Aqueduct/commit/65960ea9fc2f6bcb1900efeda7e502833cb38809))


### Dependencies

* **dagster:** add dagster-cloud and dagster-dg-cli ([#10](https://github.com/DataIntegrationGroup/Aqueduct/issues/10)) ([2b033a2](https://github.com/DataIntegrationGroup/Aqueduct/commit/2b033a2da3eda86f2306c8f0aee68ca8eb8aa298))


### Documentation

* add backfill and initial start date strategy proposal(ST2DAT) ([#26](https://github.com/DataIntegrationGroup/Aqueduct/issues/26)) ([f04e011](https://github.com/DataIntegrationGroup/Aqueduct/commit/f04e01179208b1e46f4d643689215221fe72b7f0))
* add end-to-end pipeline documentation based on PVACD HydroVu  ([#30](https://github.com/DataIntegrationGroup/Aqueduct/issues/30)) ([c4ee021](https://github.com/DataIntegrationGroup/Aqueduct/commit/c4ee02121c3b748627f293e9d4e538fad88d4cce))
* add PVACD HydroVu source mapping and expand canonical model properties schema ST2DAT-182 ([#23](https://github.com/DataIntegrationGroup/Aqueduct/issues/23)) ([58fa66a](https://github.com/DataIntegrationGroup/Aqueduct/commit/58fa66ab9ebe5e05544279b51e086e1c9182efcc))
* add San Acacia source mapping(ST2DAT-147) ([#29](https://github.com/DataIntegrationGroup/Aqueduct/issues/29)) ([94f100b](https://github.com/DataIntegrationGroup/Aqueduct/commit/94f100b71701a2cf740c3e77210735d93f5cbaf6))
* add source mapping template md file for documentation migration… ([#21](https://github.com/DataIntegrationGroup/Aqueduct/issues/21)) ([db38656](https://github.com/DataIntegrationGroup/Aqueduct/commit/db386565be7f5e7c062191e47097533a7433c5af))
* **gcs:** add storage naming conventions and agent guidance ([#8](https://github.com/DataIntegrationGroup/Aqueduct/issues/8)) ([a45f77d](https://github.com/DataIntegrationGroup/Aqueduct/commit/a45f77d3dd12ee40ff7a2209b185e7d2128968d3))


### Build System

* move-credentials-to-adc-and-secret-manager-no-env-vars-or-keyfiles ([#15](https://github.com/DataIntegrationGroup/Aqueduct/issues/15)) ([762f28e](https://github.com/DataIntegrationGroup/Aqueduct/commit/762f28ea1fbcf3711680c0539ea69b566af8716f))

## 0.1.0 (2026-06-18)


### Bug Fixes

* fetch HydroVu location list once and add asset materialization metadata ([dbd3990](https://github.com/DataIntegrationGroup/Aqueduct/commit/dbd39909b50e83f905e960ec2324bd5a4e77e7da))
* fetch HydroVu location list once and add asset materialization metadata ([8074709](https://github.com/DataIntegrationGroup/Aqueduct/commit/8074709f1db918eef535d184d2240c8460b4b0d2))
* HydroVu pagination, incremental transform, and watermark correctness ([260501f](https://github.com/DataIntegrationGroup/Aqueduct/commit/260501fba4541ec7013018bffbdf5b2172cedde3))
* update start date and bucket ([a5aceaf](https://github.com/DataIntegrationGroup/Aqueduct/commit/a5aceafd5b395e833ed67eaa8e71fa2f426e21e0))


### Documentation

* add CANONICAL_MODEL.md to project structure ([3ecb778](https://github.com/DataIntegrationGroup/Aqueduct/commit/3ecb778d50b22b0c66460d57996c4d4d450748c1))
* update repo URL in readme ([8238cc1](https://github.com/DataIntegrationGroup/Aqueduct/commit/8238cc1b2e6906548090304e2533f0fd411bfb94))
