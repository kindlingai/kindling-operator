# Changelog

## [0.3.47](https://github.com/kindlingai/kindling-operator/compare/v0.3.46...v0.3.47) (2026-12-31)


### Bug Fixes

* **operator:** bound Kubernetes API timeouts and add liveness probe ([#142](https://github.com/kindlingai/kindling-operator/issues/142)) ([8a12fac](https://github.com/kindlingai/kindling-operator/commit/8a12faceac9a50da24762a86bf5bf3ab7b6265bc))

## [0.3.46](https://github.com/kindlingai/kindling-operator/compare/v0.3.45...v0.3.46) (2026-12-27)


### Bug Fixes

* **operator:** report the engine a replica fell back to ([#140](https://github.com/kindlingai/kindling-operator/issues/140)) ([ea9c204](https://github.com/kindlingai/kindling-operator/commit/ea9c20461b28c0a595d1b28dd77e5fc514d2d579))

## [0.3.45](https://github.com/kindlingai/kindling-operator/compare/v0.3.44...v0.3.45) (2026-12-25)


### Bug Fixes

* **operator:** replace revoked encoder keys ([#136](https://github.com/kindlingai/kindling-operator/issues/136)) ([b460b02](https://github.com/kindlingai/kindling-operator/commit/b460b02ac7ae70bc6835646744ee7188b67a3c34))

## [0.3.44](https://github.com/kindlingai/kindling-operator/compare/v0.3.43...v0.3.44) (2026-12-25)


### Bug Fixes

* **operator:** report the cluster channel to the portal ([#134](https://github.com/kindlingai/kindling-operator/issues/134)) ([2ffda6d](https://github.com/kindlingai/kindling-operator/commit/2ffda6dd39ed00ace1f35395882b197cface958b))

## [0.3.43](https://github.com/kindlingai/kindling-operator/compare/v0.3.42...v0.3.43) (2026-12-24)


### Bug Fixes

* **node-agent:** keep NVIDIA settings off AMD nodes ([#132](https://github.com/kindlingai/kindling-operator/issues/132)) ([24a118d](https://github.com/kindlingai/kindling-operator/commit/24a118d2909cac5082504d7b56d7c492c437cc39))

## [0.3.42](https://github.com/kindlingai/kindling-operator/compare/v0.3.41...v0.3.42) (2026-12-24)


### Features

* **node-agent:** get the GPU from the NVIDIA NRI plugin ([#130](https://github.com/kindlingai/kindling-operator/issues/130)) ([8656e21](https://github.com/kindlingai/kindling-operator/commit/8656e217731fa0003ab803e6aeb4f73689d10ac4))

## [0.3.41](https://github.com/kindlingai/kindling-operator/compare/v0.3.40...v0.3.41) (2026-12-23)


### Bug Fixes

* **operator:** keep reference voices of live models across restarts ([#128](https://github.com/kindlingai/kindling-operator/issues/128)) ([50543b4](https://github.com/kindlingai/kindling-operator/commit/50543b42702dd6ac819b4240554d66c8a47ecb19))

## [0.3.40](https://github.com/kindlingai/kindling-operator/compare/v0.3.39...v0.3.40) (2026-12-23)


### Features

* **operator:** read recipes as JSON beside TOML ([#125](https://github.com/kindlingai/kindling-operator/issues/125)) ([5a83d30](https://github.com/kindlingai/kindling-operator/commit/5a83d302c4f66025a9382c8d6fc775bc74300368))

## [0.3.39](https://github.com/kindlingai/kindling-operator/compare/v0.3.38...v0.3.39) (2026-12-23)


### Features

* **operator:** use memoryBytes for placement only by default ([#123](https://github.com/kindlingai/kindling-operator/issues/123)) ([9d30bf4](https://github.com/kindlingai/kindling-operator/commit/9d30bf4429c599cbd8c7ad6fb27f3ab5b49ddacb))

## [0.3.38](https://github.com/kindlingai/kindling-operator/compare/v0.3.37...v0.3.38) (2026-12-22)


### Features

* **operator:** go back to the last working engine image when a new one cannot start ([#122](https://github.com/kindlingai/kindling-operator/issues/122)) ([9bbc14e](https://github.com/kindlingai/kindling-operator/commit/9bbc14eb23828533bea10e47f93ecea3e76815d0))
* **operator:** show the engine's last log line when it exits ([#120](https://github.com/kindlingai/kindling-operator/issues/120)) ([c00c249](https://github.com/kindlingai/kindling-operator/commit/c00c249b35aa653c093897aab7389ac3050cef64))

## [0.3.37](https://github.com/kindlingai/kindling-operator/compare/v0.3.36...v0.3.37) (2026-12-22)


### Features

* **operator:** record live companion model IDs from engine /v1/models probe ([#116](https://github.com/kindlingai/kindling-operator/issues/116)) ([e840fc3](https://github.com/kindlingai/kindling-operator/commit/e840fc328eb793a740850180d9ac1206a0166b13))


### Bug Fixes

* **operator:** report in-flight HA successor alongside serving primary replica ([#118](https://github.com/kindlingai/kindling-operator/issues/118)) ([b96bfa7](https://github.com/kindlingai/kindling-operator/commit/b96bfa70a083db733b59491c5d063dcf68ff397b))

## [0.3.36](https://github.com/kindlingai/kindling-operator/compare/v0.3.35...v0.3.36) (2026-12-21)


### Bug Fixes

* **operator:** rebalance HA-eligible replicas via zero-downtime successors ([#114](https://github.com/kindlingai/kindling-operator/issues/114)) ([6fdda95](https://github.com/kindlingai/kindling-operator/commit/6fdda958fe9700877116799a9e83992b36026403))
* **operator:** surface active kernel compilation steps and item progress ([#113](https://github.com/kindlingai/kindling-operator/issues/113)) ([3e47009](https://github.com/kindlingai/kindling-operator/commit/3e47009c95ae0fa123ef0249b717a5253e9351b1))

## [0.3.35](https://github.com/kindlingai/kindling-operator/compare/v0.3.34...v0.3.35) (2026-12-21)


### Bug Fixes

* **operator:** probe follower rank /health for per-rank fetch progress ([#111](https://github.com/kindlingai/kindling-operator/issues/111)) ([7c4d18a](https://github.com/kindlingai/kindling-operator/commit/7c4d18a89dc28c39dfb9f423fd8c162e4c673a4e))

## [0.3.34](https://github.com/kindlingai/kindling-operator/compare/v0.3.33...v0.3.34) (2026-12-21)


### Bug Fixes

* **operator:** report per-node headroom_bytes and allocatable_bytes to Portal ([#109](https://github.com/kindlingai/kindling-operator/issues/109)) ([61fb71d](https://github.com/kindlingai/kindling-operator/commit/61fb71d857e137d0525141b144914aebae17345d))

## [0.3.33](https://github.com/kindlingai/kindling-operator/compare/v0.3.32...v0.3.33) (2026-12-21)


### Features

* **gateway:** advertise transcribe capability on live and streaming ASR model cards ([#103](https://github.com/kindlingai/kindling-operator/issues/103)) ([835a7df](https://github.com/kindlingai/kindling-operator/commit/835a7dfb1abf93bfa85db69673d24ff911d92c71))
* **operator,gateway:** persist and serve engine /v1/models cards ([#107](https://github.com/kindlingai/kindling-operator/issues/107)) ([8a886da](https://github.com/kindlingai/kindling-operator/commit/8a886da79742926015879df4329eb9f2a6273e85))
* **operator:** Recipes 2.0 node class, unified-memory match, floating parity, and P2P recipe pins ([#101](https://github.com/kindlingai/kindling-operator/issues/101)) ([6b4eaa4](https://github.com/kindlingai/kindling-operator/commit/6b4eaa4c56a5e20d9d05749a9fd5d1ab32fadc49))


### Bug Fixes

* **operator:** bump default engine image to 0.8.14 and normalize VariantMatch ([#102](https://github.com/kindlingai/kindling-operator/issues/102)) ([870062a](https://github.com/kindlingai/kindling-operator/commit/870062a32f2d526b6354ff9bf1e9eddaff9e3542))
* **operator:** enforce &gt;= min_tesserax gates and discrete-GPU hostMemoryBytes ([#98](https://github.com/kindlingai/kindling-operator/issues/98)) ([68ce5f0](https://github.com/kindlingai/kindling-operator/commit/68ce5f045fdd2f11e3853e4ea40095fe95de94c3))
* **operator:** report fetching state during engine weight downloads ([#105](https://github.com/kindlingai/kindling-operator/issues/105)) ([f808731](https://github.com/kindlingai/kindling-operator/commit/f808731d8d9ff2231b22fe224291472a2a68ce81))
* **operator:** skip TESSERA_MEMORY cap on fixed-shape non-LLM workloads ([#106](https://github.com/kindlingai/kindling-operator/issues/106)) ([612c034](https://github.com/kindlingai/kindling-operator/commit/612c0349e6464521219adb5a3298cfb8d40af7b1))

## [0.3.32](https://github.com/kindlingai/kindling-operator/compare/v0.3.31...v0.3.32) (2026-12-19)


### Features

* **operator:** tunnel SSH to GPU lending sessions ([#94](https://github.com/kindlingai/kindling-operator/issues/94)) ([2cf1f73](https://github.com/kindlingai/kindling-operator/commit/2cf1f73538c204ef8d71106768dce99c140936eb))

## [0.3.31](https://github.com/kindlingai/kindling-operator/compare/v0.3.30...v0.3.31) (2026-12-19)


### Features

* **operator:** add the cluster consent setting for GPU lending ([#90](https://github.com/kindlingai/kindling-operator/issues/90)) ([80cbff0](https://github.com/kindlingai/kindling-operator/commit/80cbff02c6b3745a702474b5176bc91f18ad8470))
* **operator:** evict GPU lending sessions on reclaim, expiry and low memory ([#92](https://github.com/kindlingai/kindling-operator/issues/92)) ([2dd3f99](https://github.com/kindlingai/kindling-operator/commit/2dd3f99c5d71b67df44299d089b07f5b97259920))
* **operator:** run GPU lending sessions as Pods on idle nodes ([#91](https://github.com/kindlingai/kindling-operator/issues/91)) ([33c2a34](https://github.com/kindlingai/kindling-operator/commit/33c2a34af55247d2943f082f7122a4219d7e15aa))


### Bug Fixes

* **operator:** report cached prompt tokens in usage buckets ([#88](https://github.com/kindlingai/kindling-operator/issues/88)) ([59133d4](https://github.com/kindlingai/kindling-operator/commit/59133d47a229abbb0538ac22bc9604dc6e2f3649))

## [0.3.30](https://github.com/kindlingai/kindling-operator/compare/v0.3.29...v0.3.30) (2026-12-19)


### Features

* **operator:** take routes and recipe keys from the cluster's engine ([#86](https://github.com/kindlingai/kindling-operator/issues/86)) ([0fb33ab](https://github.com/kindlingai/kindling-operator/commit/0fb33abfcbdbd77a99483f71e1a2d231efc68be3))

## [0.3.29](https://github.com/kindlingai/kindling-operator/compare/v0.3.28...v0.3.29) (2026-12-18)


### Features

* **operator:** add peer-to-peer model distribution support ([#84](https://github.com/kindlingai/kindling-operator/issues/84)) ([96c201d](https://github.com/kindlingai/kindling-operator/commit/96c201df903786fed7dfe88156f3101975f2e425))

## [0.3.28](https://github.com/kindlingai/kindling-operator/compare/v0.3.27...v0.3.28) (2026-12-17)


### Features

* **operator:** add high-availability rollouts ([#81](https://github.com/kindlingai/kindling-operator/issues/81)) ([e051215](https://github.com/kindlingai/kindling-operator/commit/e05121535f72acb95677239b8aabb4ce675c44c0))
* **operator:** add maintenance windows for update-driven restarts ([#79](https://github.com/kindlingai/kindling-operator/issues/79)) ([3633145](https://github.com/kindlingai/kindling-operator/commit/363314599da3fde6b7b58abd2b538e96f82f63a8))
* **operator:** float models across hardware variants ([#82](https://github.com/kindlingai/kindling-operator/issues/82)) ([57615b2](https://github.com/kindlingai/kindling-operator/commit/57615b20faef8e4bca7812d5161b02baa4398e25))

## [0.3.27](https://github.com/kindlingai/kindling-operator/compare/v0.3.26...v0.3.27) (2026-12-16)


### Features

* **gateway:** configure upstream retries, failover, and replica health ([#75](https://github.com/kindlingai/kindling-operator/issues/75)) ([9b80df6](https://github.com/kindlingai/kindling-operator/commit/9b80df6396fc82a677136644b10bec2057d791db))
* **gateway:** make multipart request body limit configurable ([#73](https://github.com/kindlingai/kindling-operator/issues/73)) ([60b83e4](https://github.com/kindlingai/kindling-operator/commit/60b83e489f9392fda958a219f794fc0dc170d7a9))
* **operator:** manage sticky sessions automatically for horizontally scaled models ([#76](https://github.com/kindlingai/kindling-operator/issues/76)) ([5290def](https://github.com/kindlingai/kindling-operator/commit/5290def02f8ff65475cf5c6f4f8f2911fc8c7784))

## [0.3.26](https://github.com/kindlingai/kindling-operator/compare/v0.3.25...v0.3.26) (2026-12-16)


### Features

* **chart:** add gateway Ingress/HTTPRoute exposure and extraObjects ([#71](https://github.com/kindlingai/kindling-operator/issues/71)) ([c643bdb](https://github.com/kindlingai/kindling-operator/commit/c643bdbf5b216deb935eb812923537cfcc8c7f9c))

## [0.3.25](https://github.com/kindlingai/kindling-operator/compare/v0.3.24...v0.3.25) (2026-12-15)


### Features

* **operator:** forward specific removal block reasons from model-loader ([#69](https://github.com/kindlingai/kindling-operator/issues/69)) ([a667094](https://github.com/kindlingai/kindling-operator/commit/a66709410a7ccdc9ec7c82d32d619e3e58dfd488))

## [0.3.24](https://github.com/kindlingai/kindling-operator/compare/v0.3.23...v0.3.24) (2026-12-15)


### Features

* **api:** make workload an open validated string instead of a closed enum ([#66](https://github.com/kindlingai/kindling-operator/issues/66)) ([6bab06f](https://github.com/kindlingai/kindling-operator/commit/6bab06f4655b5e05610bf8d4033340c3b8f3097b))
* **operator:** surface engine container log tail before /health binds ([#68](https://github.com/kindlingai/kindling-operator/issues/68)) ([ef84847](https://github.com/kindlingai/kindling-operator/commit/ef8484778a518b7ec54cd9ab1d345efc4879d6ac))

## [0.3.23](https://github.com/kindlingai/kindling-operator/compare/v0.3.22...v0.3.23) (2026-12-15)


### Features

* **operator:** add decide workload, rebalancing, and rich replica status ([#64](https://github.com/kindlingai/kindling-operator/issues/64)) ([164416c](https://github.com/kindlingai/kindling-operator/commit/164416c96b8b64461f30b63d192a90dea0dab558))

## [0.3.22](https://github.com/kindlingai/kindling-operator/compare/v0.3.21...v0.3.22) (2026-12-15)


### Bug Fixes

* **chart:** omit default cluster.channel from values.yaml for CRD upgrades ([#62](https://github.com/kindlingai/kindling-operator/issues/62)) ([9747d0b](https://github.com/kindlingai/kindling-operator/commit/9747d0b46b13560fa5b926503ea5f816509991e6))

## [0.3.21](https://github.com/kindlingai/kindling-operator/compare/v0.3.20...v0.3.21) (2026-12-15)


### Features

* **operator:** auto-update tessera, model-loader, and mentat via cluster channel ([#60](https://github.com/kindlingai/kindling-operator/issues/60)) ([68822b8](https://github.com/kindlingai/kindling-operator/commit/68822b80c58d64c33b4385a453d3a9dcef2aed95))

## [0.3.20](https://github.com/kindlingai/kindling-operator/compare/v0.3.19...v0.3.20) (2026-12-15)


### Bug Fixes

* **ci:** pass --repo to gh release upload in publish job ([#58](https://github.com/kindlingai/kindling-operator/issues/58)) ([e2dc53c](https://github.com/kindlingai/kindling-operator/commit/e2dc53c72f4d608f623ff2993b7ca196bb9a5153))

## [0.3.19](https://github.com/kindlingai/kindling-operator/compare/v0.3.18...v0.3.19) (2026-12-15)


### Bug Fixes

* **ci:** simplify operator canary release and promote workflows ([#56](https://github.com/kindlingai/kindling-operator/issues/56)) ([1c7e4ae](https://github.com/kindlingai/kindling-operator/commit/1c7e4ae849b925c7e709a3730d254566e3a6535b))

## [0.3.18](https://github.com/kindlingai/kindling-operator/compare/v0.3.17...v0.3.18) (2026-12-15)


### Bug Fixes

* download the operator chart before checking candidate checksums ([#54](https://github.com/kindlingai/kindling-operator/issues/54)) ([0df7224](https://github.com/kindlingai/kindling-operator/commit/0df72241da80b02135a7a12ebc05b438e917c6b7))

## [0.3.17](https://github.com/kindlingai/kindling-operator/compare/v0.3.16...v0.3.17) (2026-12-15)


### Bug Fixes

* **ci:** scope operator checks and reuse release fixtures ([#52](https://github.com/kindlingai/kindling-operator/issues/52)) ([4c93187](https://github.com/kindlingai/kindling-operator/commit/4c931874a17d34124a11379d37b66743386261c1))

## [0.3.16](https://github.com/kindlingai/kindling-operator/compare/v0.3.15...v0.3.16) (2026-12-15)


### Features

* **operator:** follow signed stable and canary Tessera releases ([#49](https://github.com/kindlingai/kindling-operator/issues/49)) ([1630c99](https://github.com/kindlingai/kindling-operator/commit/1630c996bfd1a4e7a2b955151b8e70b106369def))

## [0.3.15](https://github.com/kindlingai/kindling-operator/compare/v0.3.14...v0.3.15) (2026-12-14)


### Features

* **gateway:** advertise and route live conversations and speech ([#46](https://github.com/kindlingai/kindling-operator/issues/46)) ([9435027](https://github.com/kindlingai/kindling-operator/commit/94350274b8d583bd8354023ece3f03b57d3670c9))
* **operator:** admit and cache single-node Live Voice ensembles ([#45](https://github.com/kindlingai/kindling-operator/issues/45)) ([0d07609](https://github.com/kindlingai/kindling-operator/commit/0d0760939a0bf8c6a0ef5a7a9d6f9bfb73913fca))

## [0.3.14](https://github.com/kindlingai/kindling-operator/compare/v0.3.13...v0.3.14) (2026-12-14)


### Bug Fixes

* report live transfers and completed file selections ([#42](https://github.com/kindlingai/kindling-operator/issues/42)) ([46f2d31](https://github.com/kindlingai/kindling-operator/commit/46f2d319e0a38e388c254e4c66d430f07037d9ab))

## [0.3.13](https://github.com/kindlingai/kindling-operator/compare/v0.3.12...v0.3.13) (2026-12-14)


### Bug Fixes

* default to model-loader 0.3.2 and Tessera 0.7.7 ([#39](https://github.com/kindlingai/kindling-operator/issues/39)) ([252d239](https://github.com/kindlingai/kindling-operator/commit/252d239b3aa58f881b56c7fb53ecdb84a14bf4e7))

## [0.3.12](https://github.com/kindlingai/kindling-operator/compare/v0.3.11...v0.3.12) (2026-12-14)


### Features

* reconcile model pins and report sharing key retries ([#37](https://github.com/kindlingai/kindling-operator/issues/37)) ([043343f](https://github.com/kindlingai/kindling-operator/commit/043343f3a8338d14495d446abbbbd8644f8d5682))

## [0.3.11](https://github.com/kindlingai/kindling-operator/compare/v0.3.10...v0.3.11) (2026-12-13)


### Features

* **operator:** let the portal control donation on newly enrolled GPU pools ([#35](https://github.com/kindlingai/kindling-operator/issues/35)) ([5a1bd3a](https://github.com/kindlingai/kindling-operator/commit/5a1bd3a5fecbde9225d85520db8f0c8d9c959db6))

## [0.3.10](https://github.com/kindlingai/kindling-operator/compare/v0.3.9...v0.3.10) (2026-12-13)


### Features

* **operator:** add detect workload and CPU-only GpuAccess::None node support ([#28](https://github.com/kindlingai/kindling-operator/issues/28)) ([7fae66e](https://github.com/kindlingai/kindling-operator/commit/7fae66eb0e58509b27650b48866eb74bed635fdc))

## [0.3.9](https://github.com/kindlingai/kindling-operator/compare/v0.3.8...v0.3.9) (2026-12-13)


### Features

* share compatible worker DaemonSets across node classes ([#32](https://github.com/kindlingai/kindling-operator/issues/32)) ([acc0f89](https://github.com/kindlingai/kindling-operator/commit/acc0f896eabddd4f77da94f9ea5ae426ccf0d3e4))

## [0.3.8](https://github.com/kindlingai/kindling-operator/compare/v0.3.7...v0.3.8) (2026-12-13)


### Bug Fixes

* **chart:** let Argo CD track the cluster and operator workloads ([#29](https://github.com/kindlingai/kindling-operator/issues/29)) ([297c657](https://github.com/kindlingai/kindling-operator/commit/297c6578bc979e78bce0e4475f2fa6469f2cb9aa))

## [0.3.7](https://github.com/kindlingai/kindling-operator/compare/v0.3.6...v0.3.7) (2026-12-13)


### Bug Fixes

* use origin-form WebSocket targets in the inference gateway ([#26](https://github.com/kindlingai/kindling-operator/issues/26)) ([d1758cd](https://github.com/kindlingai/kindling-operator/commit/d1758cd37a05b895944345862f4bcac58db5622f))

## [0.3.6](https://github.com/kindlingai/kindling-operator/compare/v0.3.5...v0.3.6) (2026-12-13)


### Features

* control inference placement, streaming and metrics from the portal and chart ([#24](https://github.com/kindlingai/kindling-operator/issues/24)) ([b261800](https://github.com/kindlingai/kindling-operator/commit/b2618001bdb0490dbdf6676f103d230fbbd6bc7d))

## [0.3.5](https://github.com/kindlingai/kindling-operator/compare/v0.3.4...v0.3.5) (2026-12-13)


### Features

* discover GPU workers and gate inference and donation separately ([#22](https://github.com/kindlingai/kindling-operator/issues/22)) ([5858e74](https://github.com/kindlingai/kindling-operator/commit/5858e74b85a2d5cb3bd5a3d3a2926f7e0d410386))

## [0.3.4](https://github.com/kindlingai/kindling-operator/compare/v0.3.3...v0.3.4) (2026-12-13)


### Features

* manage shared seeds, node caches and retained deployment data ([#20](https://github.com/kindlingai/kindling-operator/issues/20)) ([d75bf62](https://github.com/kindlingai/kindling-operator/commit/d75bf62eeee7bde27f3d58673e2aa06812c47a94))

## [0.3.3](https://github.com/kindlingai/kindling-operator/compare/v0.3.2...v0.3.3) (2026-12-13)


### Bug Fixes

* **operator:** roll shared pod changes one model replica at a time ([#18](https://github.com/kindlingai/kindling-operator/issues/18)) ([2274886](https://github.com/kindlingai/kindling-operator/commit/2274886ee2747eb37c12ffb783cd371d55fca599))

## [0.3.2](https://github.com/kindlingai/kindling-operator/compare/v0.3.1...v0.3.2) (2026-12-13)


### Features

* **operator:** persist model data and wait for each loader catalog ([#16](https://github.com/kindlingai/kindling-operator/issues/16)) ([5c60868](https://github.com/kindlingai/kindling-operator/commit/5c6086818571af959215eb669b28c3c057459d6a))

## [0.3.1](https://github.com/kindlingai/kindling-operator/compare/v0.3.0...v0.3.1) (2026-12-12)


### Features

* **operator:** honor recipe profiles and default reasoning effort ([#13](https://github.com/kindlingai/kindling-operator/issues/13)) ([0e90de5](https://github.com/kindlingai/kindling-operator/commit/0e90de535510f591e30607a4160509efa306cb9b))

## [0.3.0](https://github.com/kindlingai/kindling-operator/compare/v0.2.2...v0.3.0) (2026-12-12)


### Features

* report pinned models to the portal on request ([#11](https://github.com/kindlingai/kindling-operator/issues/11)) ([53ac243](https://github.com/kindlingai/kindling-operator/commit/53ac2433abe4f14ec776f2583ca4e7d708f77af8))

## [0.2.2](https://github.com/kindlingai/kindling-operator/compare/v0.2.1...v0.2.2) (2026-12-12)


### Bug Fixes

* **chart:** package Artifact Hub metadata and installation instructions ([#7](https://github.com/kindlingai/kindling-operator/issues/7)) ([8b46bc7](https://github.com/kindlingai/kindling-operator/commit/8b46bc7c56295c25747ffe3fefb6a92c0ac35871))
* resume donation after a successful GPU check ([#8](https://github.com/kindlingai/kindling-operator/issues/8)) ([bd1a12f](https://github.com/kindlingai/kindling-operator/commit/bd1a12f3d11fa110d920724d3e764dc9c78d34a9))

## [0.2.1](https://github.com/kindlingai/kindling-operator/compare/v0.2.0...v0.2.1) (2026-12-12)


### Bug Fixes

* keep observed encoder state out of the live donation gate ([#5](https://github.com/kindlingai/kindling-operator/issues/5)) ([63ab163](https://github.com/kindlingai/kindling-operator/commit/63ab16305c396f654a2ec57744cbcc893d7a7bf4))

## [0.2.0](https://github.com/kindlingai/kindling-operator/compare/v0.1.0...v0.2.0) (2026-12-12)


### Features

* link clusters to the portal, serve authenticated traffic and schedule encoders ([#3](https://github.com/kindlingai/kindling-operator/issues/3)) ([3d703ea](https://github.com/kindlingai/kindling-operator/commit/3d703eaa42b19dcd749e9bbd9031c4c819623193))
