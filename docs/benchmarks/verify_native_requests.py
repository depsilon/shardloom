# SPDX-License-Identifier: Apache-2.0
"""Verify the request chain and reconstruct recorded clocks without any engine."""

import hashlib
import json
import runpy
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path
from statistics import median
from typing import NamedTuple


class Snapshot(NamedTuple):
    directory: str
    manifest: str
    revision: str
    tree: str
    final_component: str
    components: int
    inventory: int
    surfaces: str | None = None
    installed_tests: int = 615
    ranked_formats: tuple[str, ...] = ()
    operator_work: str | None = None
    disposition: str | None = None
    public_tests: int = 475
    cli_tests: int = 1692
    workspace_tests: int = 3427
    public_clocks: str | None = None


ROOT = Path(__file__).resolve().parent
PRIOR = ROOT / "native-requests-source-2026-12-14"
SERIES = (
    Snapshot(
        "native-requests-scans-2026-12-15",
        "b277352ce8bcf410db58821f5c2964787d60125b85c96f2f26574dc8549aa21a",
        "70e1d4f32f00f5bc281b195275f1dac74f7b334d",
        "8f132dad6419ec75e749edd51b3abb9083b09ffc",
        "partition-file-admission", 20, 4945,
    ),
    Snapshot(
        "native-requests-grouping-2026-12-15",
        "16d443aee654110dbb1e03be2ba34e336a70fdd7b922d2d17464998a98c01ed2",
        "3c26f9c29f600008071cfb6f00fd0ff0c3657f72",
        "3172edc0ea798828c1f7afd994078e77c79b72c6",
        "held-join-validation", 7, 4985,
        "b54ca5094b8223d2b54c077a4cc8d12a657c80a0009c9ba7a48a130be8da4056",
    ),
    Snapshot(
        "native-requests-operators-2026-12-15",
        "d9829179901a7212a70bbc3e27992e73bfc4adcf1f49e6394f3dc52e70e63e10",
        "6c52d0a85ae3ecf96a89987eef8ec450337eb4c1",
        "6245f0f3a82a64a18c750c66a0b3ca8b509c4c69",
        "verified-source-operators", 9, 5022,
        "04f79501198b55d77a03bb0705b9ea7d7e30bc0b46d66829d7a16b0fc75c6802",
        installed_tests=616,
    ),
    Snapshot(
        "native-requests-shared-engine-2026-12-15",
        "cfae7d5589ca4e10facd58e6ddbcb9741cb8f33111f9b5d3bde8f8abbe9c37e1",
        "b11de4c1d93cb23b1ef5e6c92ec5fdf354863f5d",
        "bab261669cdbc25dc4fcc84569ecaca15f6307c9",
        "shared-count-merge", 10, 5045,
        "7352e873b8ed01ce7e10ed49c18688723ff1d7525dab109754cba5d5d346296c",
        installed_tests=618,
        ranked_formats=("arrow-ipc", "parquet"),
    ),
    Snapshot(
        "native-requests-join-output-2026-12-15",
        "97be48ee07dd650f8452d40cc31740034a9b6d9f10a81a47e2c4cdc8e9d27078",
        "bd5131d7e9ac04319a39c49415285d80df8fbdb5",
        "209c064d52f54d683c4a09105fd0ea7ee58d7979",
        "187-shared-output-integration", 12, 5083,
        "5ba40daa2bb6c9bd670d506d921bd5ef0633aa0e2b155b8a36d35b10fcf2370a",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="b54379d3b84614382974c97f2072adbb42e803a217f9b7856d638437692a5d89",
    ),
    Snapshot(
        "native-requests-integer-ranges-2026-12-16",
        "6d54fb35fe56386f202ad9d8fcb4c67a5fb68b07776f749a863b7a0d7f888e9a",
        "b2c6276703d6435382676ef1434f03c3cf8bef70",
        "6a10602abe482c5126ee18ff2aff4e1c5bab0605",
        "219-bounded-window-storage", 7, 5115,
        "6105676c46c7a14f4a3100695079d0eb38fd74955987c9e4798f435ad0ae7026",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/outer-null-identity",
        "0dba91e3ae08e31e47fee7de7b94f67d35c8bec3ec8cdac354103c6925cb5228",
        "c0d71325d6e45b41337b8938f69291314af95e56",
        "45bb8d4a7e8ed59b3ae841b6df5f5dc04856acd9",
        "228-checked-matched-null-inputs", 2, 5118,
        "9ef7d6f547848c748efde93d5e02be15caa9750f5aa854dcde83d6e6851560ff",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="repair",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/consecutive-join-keys",
        "a382cd66f4d2d0d13c0263fdb4c5b9a9ceb54f6e0032f3568eb5d8a419f35e93",
        "0efa7c9d1d45c2e0df3c1c1d6c65bfad5f5dd151",
        "1887beb27ff229dc1f8d61b8de6dca095f5ce07b",
        "240-measured-positional-joins", 2, 5123,
        "6538ff7cb9e8a7966bc19bb2bf6df52f92a01226f0a3e174509f96f05c238775",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/rolling-window-frames",
        "f67f51918b1467d336b16f1a148307f86f3eade497354aafe6bbc8eea999c9b2",
        "83f8ce750628d611eff5e84b1fb1d7891d22b058",
        "e51ae41be4dcfc952553d1b36722a3c6d106baef",
        "241-measured-reversible-window-state", 2, 5126,
        "7eddec82252c2640978dbace97cbf82f02ab95f22ad60569860a9ca679e241ec",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/typed-column-owners",
        "6892eaadb216d74c7cbdddae65d5968debbb4269239e4befebd85d20267eec15",
        "e841e0e1c7fa15119d261dca9aed71f2c016a0be",
        "cdb0184f94c1d2cdb0bfaa41305f8396deff0557",
        "242-measured-typed-owners", 2, 5129,
        "2917cf8406e6bbdaeddd8798bfafade351c0662d507b8b4662fa081738818dfa",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/resident-dictionary-validation",
        "53959e692a2c247d8d92cb3a71a3b438ae24e50db65e33c51360689cf1fc637c",
        "424925ad3f59381605b834918578289ab414bd2d",
        "04c4d9e857ca0ebcf71b16511d440c4550bdb650",
        "243-measured-resident-dictionaries", 2, 5129,
        "d8ebdcc672b0a6d7ff9724383375f614eb443782af2028c2f309aaebfa212b1e",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/summary-range-caller",
        "c38338c203af37884482acea6d1193e5b6a4417dc97006a62daf82bed7271969",
        "6807683542ed6258924f08cd8294a9f713dd5315",
        "1707bd13b11176cb28b5afebff92f682cacb2416",
        "244-measured-caller-range-progress", 2, 5129,
        "07c7b722a294a9d3fd482db4dad7a22317378a5922d1937c1dd998981b8b713c",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/window-batch-cursor",
        "85aed723548788abca2eb3aeaf26883016bdc18365fab6d2dc5976ed75f3a6bb",
        "2311ab704c9e095c3dc54aa7547388f2976435df",
        "163ff2d6c95af46e317ea98dcde7b3207af38455",
        "245-measured-window-batch-cursor", 2, 5130,
        "613144c84f9452802bf8c907d22a6474ba5f12452d3ab0d405fe70f6bb38fa8c",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/stable-group-positions",
        "12a77f5bd0f7b57168c3f969a4e70273dcb605dd7fcd6a2def24b53530a2e5e2",
        "a02a02ca002f8090ac02cb814660d1e486cfd802",
        "3bd01839124df518d12275af2d8523c4a16fb594",
        "246-measured-stable-group-positions", 2, 5131,
        "30bc937bf52cd6fc49975aa262f6c36dbd8348ef24a688b6a1c1fe5f7213ec8b",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/build-dictionary-positions",
        "736ab3a7d6b06bdb6867313b5430fa7faf3406893509d34e23d71adb18a38238",
        "f7e2b79193e166a76f04cdf072e0651af82bca02",
        "a7618586afc980ef937c3f56280b3811a222f05d",
        "247-measured-build-dictionary", 2, 5133,
        "cf4cb37cc19472d7cb11a56657576f1b1f6ff0f576f8cc3bf19b528eaac49106",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/compressed-ipc-grant",
        "55661650c22223ca991ccb554c0418b5c13e4066fdf434ca50c4cc507d4a8e91",
        "56e787d8effbae15b5162fa30bdfc2208b9c0e3f",
        "5036df8d1379c8288cefd96ee39b81b606c2d54f",
        "248-measured-ipc-buffer-grant", 2, 5131,
        "36562ac9e4e93540e316396201db5befb1370fb432f2cd3ca40823b0bee8cfe1",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="repair",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/discarded-integers",
        "3b28c24946face5da9a090c4c80843adcf91d00cf060cf551a25c4bd5add7940",
        "c6b1d82f97ee45adf792e4c7ca76e63dd5141e93",
        "a0c66973b3223b57ea9783d653934650ce38f906",
        "249-measured-discarded-integers", 2, 5135,
        "fe2cb482f75ca0a8c8e845bfda648b80a9115f30fdf670b0fe84a931ea1814f1",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/bound-join-keys",
        "00c5a717f7738ee1fc5b46d3a567cbc2de4b598de610c29ff707b25ceba475c2",
        "7d5c256af3940abe336bac0737b53683edb05d19",
        "2074bf46046dc7f8abe9df09b672498aedac1508",
        "260-measured-bound-join-views", 2, 5137,
        "fc8b7c61295426e907f7394b648338ccd1106bded691d95f97ddcbc17065ee4e",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/masked-build-text",
        "241840d3e5d7a16c3be260610b45aa1c55a3859b13c6bd69d61dbcd75a2b8602",
        "1fb9cf5e010a423c78d8be164599ebf0f266f123",
        "7ffaba9f1cbc433568ed52e3c7260c594f9fe44c",
        "261-measured-masked-build-text", 2, 5139,
        "f994606d2c26d64dcaf710ffabd32f6dbf2d73779b2e211cc560fde70b2b84ee",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/decimal-coefficient-binding",
        "daee728eb660900089cc0707999260048035e6412874aca45e49129a1f3a3a45",
        "07017b275d0abafa388fc39cddbd4efe0fb74dcb",
        "90a32d9b1c7ec97913fa3a2289c01f6ebfd3f13a",
        "262-measured-decimal-buffer-binding", 2, 5140,
        "0ffa4601f272224ccb281fb40af2ad2af6695603de8de3dbb35a10f01eb6a6a1",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/integer-rank-frequencies",
        "5fe8d7737ef20804098810af0d7658926d74873b734bfba4bda837d85ad9edb8",
        "74507f0c290c9819ad58531f5d5eb6399aedb7c5",
        "7c2d2bcaddc5d60acd5d35fa6cff30d4646d08a5",
        "263-measured-integer-rank-runs", 2, 5141,
        "e0ed915d640127d0e04bd625be8efacf76a705574756229203b7b1ddc8a84f2f",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/bounded-window-ranges",
        "f54bda43c361bee7e59febbcba12bd87d925f7bb42fd671e9bcc3d994b975372",
        "d869b776169d81404e900bfac579a0330b487e51",
        "e1fbd0af4e604c26abebad7435f78555295a1ce0",
        "264-measured-bounded-partition-reduction", 2, 5143,
        "fc3a7d964ec3c94b21f3c5e48312387ef6b772b53c0f9e6772334e60801415fd",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/length-comparisons",
        "e55c5b84e02c663c28aa94a019de36747ed866ed8c500c5999575b9d22a96345",
        "61d2642beb6fb3d5cbaaa4149bc24bfd1c50e178",
        "44218f5a06246ca859424e159d3cac768e0d55f9",
        "265-measured-length-comparison", 2, 5143,
        "388b82afe6237e48b31f02a3189a31150c5caeccf49054be59790ba858835316",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/encoded-text-validation",
        "0a5b3f8d5664efc9555c09908e5f5df53bc4adf75cc5513e104e8830d5a59797",
        "40f4d967d068c8251937ceb8fdabe2ec51399a3b",
        "670c11d656a62ed9c976294a544695c0feeb2bf5",
        "267-measured-encoded-text-validation", 2, 5143,
        "9c301da46ee7610606e73efdceeb4a136e6ecde45fe7ceac8c499a5ef81093f7",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/proved-membership",
        "64c181417860bdd091faae7b86122ceb4d70431b1405e73bbc6130c9792d6f41",
        "efc5dff4b1368c75a92b8d824bc845db16f5ff73",
        "364f8e8e03fb689a4380a4b1f2a8b7ef764f6b79",
        "269-measured-integer-membership", 2, 5143,
        "e5fcbfc1618e252a06861383521387cd9a13e973e495866a8db72fe715d0f82d",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/set-membership-decisions",
        "ecc76941c7beb9257e7c9c27c4bf4c34af6ea1fbea066cbd0c93a1302ebb9441",
        "b19a0d5f17f4552423e1a14d868ec9f362745157",
        "2ac9c46110f67c08defd2dccc84669f60f7c1bce",
        "271-measured-set-decisions", 2, 5142,
        "ed33225767451f8e7e53226774dc19945972bc498e817537a13074a1a7c4d48e",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-operator-trials-2026-12-16/moving-coefficient-words",
        "ad82f286b9b552820c631c14a004a9e931c77b6dd58dac99c2ad943969b37ec9",
        "7158de3712a73117b04934d194b81f07294a38be",
        "e55c2b20d170f53c233eacab0ada0e78570fa865",
        "273-measured-moving-coefficients", 2, 5144,
        "47c4864907565370fcaeebae39634feff97c739c560fca50c7fcc2179ec35ed5",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/shared-right-ordinals",
        "739a48a0fac2d1668b560809f08da69a7454bf3ee801b14254b383b4433ab4ef",
        "83dac3b3e27f7b59cc3621acc70b5a56c706c7ed",
        "61efaea76920cb7c72dc8e0bdf79fb9502ea2e37",
        "289-measured-set-probes", 2, 5147,
        "fc8e9bedee0d3ccea524a5c67442e570baa7a82cd748f5e5abec53f204b944c1",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/projected-replay",
        "0a59bfdfb1bb74dd7692373748911b4a33b44572d806fb0e05a3038821725717",
        "e0e043e5c1498e86c44a35a7daf8f71d7591e748",
        "5162b71d87113a26987e5e322fb5e3098103681a",
        "291-measured-projected-replay", 2, 5147,
        "e70fb5cec656a006c92bac4d04b8b34f6c1c2446d85bcda86a53e9fe12ab6124",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/held-membership-demand",
        "fa263342c1a2881125d95b207635f3181eeca20148c7e96f3452daeac4a962ad",
        "6f6faf65041d4c0c768dbc59320d6391c7f72f93",
        "3c13f607eef05fd2880b2ef395f2492716610c3b",
        "294-measured-membership-demand", 2, 5148,
        "0931cc894110aa1ddb3040ef604fe73ca952debf8a89f8e6a6c7c7749dda5572",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/signed-membership-directory",
        "c0c7a31ca664f2d4d159838eccd6a740ce0dc8384f8fc9609b8a8125e88bb4ba",
        "d965a214d1d91445a8e9c21270b3a20ef785c2d7",
        "ef57ecb6df5b3645e00dea11c69deb33075054c2",
        "296-measured-membership-directory", 2, 5149,
        "b1a2000c44e44bec5c6a7ea6110bbf5571713a6ae6ff717dbb741babd8f7f9ed",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/reverse-partition-scatter",
        "d8f0c43cf80cd580f80759e6b3b15caa4dd027331a836f01fc66596a0dc67f50",
        "b0223073c050298947eeb0b409bebc5a79ea67a4",
        "b9af0fecacb1f4142cf40a3df9837db4941274c3",
        "298-measured-reverse-scatter", 2, 5143,
        "b47ecfa112494d3d2d97b03f61e7cc4fc999f34e774a0b8fd0ce232b859111c8",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/moving-window-edges",
        "99179110814909f54edb537e222e67c5e0975096b4a60dd6c1213817c04cfc7b",
        "d06b933a13b8574751e43fc91bf118e430e2483f",
        "a691b9aa764d8479ffa80a8961eb17211ad399ea",
        "300-measured-window-edges", 2, 5146,
        "6455dc29281bfa8b00d5d93e3200fce594b92fccf8ca429f17a6baee874d09c1",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/source-sized-group-directory",
        "df91f7e4a57df9f151f0934249708c0e3a054de4c1c2b7f7a0e2c74d4bcd383c",
        "21de19cc4cb6f458d20bfdc5472a005343c1976f",
        "271a9485ec39cc4a68e5eeb1d9eeeeffb3816f24",
        "302-measured-source-group-sizing", 2, 5146,
        "2ec11251e0c0b09337cb83214f15fe0f41807aa81ec23c1a94380eaae3de3bef",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/length-filter-masks",
        "77c7b1b314f22fbb57e1c594e1f6213537624d45d8bdac07d0229bde9a8187b4",
        "992bd42abbfbdf2cf6fc00f821fd21c9d15330c2",
        "17aba1cb7790efebac3b28f9b6ca7e849ca5dc7a",
        "304-measured-dictionary-filter", 2, 5150,
        "19f7b042beeeeeb733407178bd08fa3a8f56139272445c5efb8d6e3d04371b67",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/local-file-read-gaps",
        "da46451c6a0ad9dc086c977977809b7c44d3d90558c6d7cab17cb4d69f7bf18a",
        "faff005f2f5dac8e570b81d324a60d89878df9c0",
        "95782601ff625978904f677024a356dcc2fa69b9",
        "306-measured-local-file-gaps", 2, 5145,
        "91c81ff332931de64708526ae5758121ac03b4817af0882d0d9e3bf6c77b8084",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/exact-integer-frame-totals",
        "d4f417f3b8a2e36c19f42216c5ea5bb2acaf3263ad9609bf69f947825ef80791",
        "7e8540d01ddffa1acaa6650efe301a6c3ea03810",
        "3200dd0cbf95e349d8a48336599f72090c3901dd",
        "308-measured-integer-frame-totals", 2, 5147,
        "cdfcf72173168fc037c6e207c9619edb5e9e3d689a19cf0f51e7f70f95d2e55e",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/sealed-existence-orders",
        "fac3a418547d450f57b4c419d5546dc673555420c5ad219316cf07565a6676ac",
        "4a9210e655a315364a2388ae387f0001415d9671",
        "8c3903aeb02ac34086e40e9cd9b18d82a0317343",
        "310-measured-existence-orders", 2, 5151,
        "12125739d3e88458243e52da55d546c31003d0ff07c64747f183d82289b456d9",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/bound-list-coordinates",
        "6d6d52e79b8ad169b9410c5d64313bd4fdbe1b0e58ef46765a07f3033128db6c",
        "0629bdda42a808d5c8d0bc295383c4ea4dfb01bc",
        "2261b781999fda3c860edaa6a0b38974a72635fe",
        "312-measured-bound-list-coordinates", 2, 5153,
        "b923fb265a65daf25f5abe21f7784707c257ebdb36d1b38d003209ff35937c62",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/neighboring-key-probes",
        "aacc37e91514f338293a0aeed53336cbbf6075af845bad2556dd93de10049cbf",
        "dc23f599c86f9ac73dec7ddac53954b6f9804a48",
        "45b133bfb88c7e2217d199f82a38fb864596080c",
        "314-measured-neighboring-probes", 2, 5154,
        "ab57f0890399f335f9ab076e6833117677cdc0c5db275d6c332cf841f3b5b28f",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/deferred-window-candidates",
        "eb859dc8ad979bcb41352b8a91874faa0a048258ca6d8382e784bbe32b64174e",
        "1bb8a4f3dc02e0d87f1cd1a44cc29c7244059500",
        "daa5044c8e48f25c6cfddc525dbe2245c0fc1abf",
        "316-measured-deferred-window-candidates", 2, 5156,
        "4c379b33728717666fe2d298baee87c0bd7187c830b341866fd03184e277c7f2",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/navigation-winners",
        "9826192708d40f12a70a1205ccda9f9b23ee4d9d30aa0ed5d5f1d1c670d397f6",
        "34a826aa25fa7a71db7f054e9123ea45d785e0d3",
        "58fe87077c7d43722c9c92368bbd2c6b2badb118",
        "320-measured-navigation-winners", 2, 5161,
        "c2cbe8d8cbf107c0b4ece071b7edb5f36c82dd1042081259074b361c6477244a",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="2f7b06f80e91b50ea453549a9862997982065f19152e0ce79bc07af4edf9238b",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/shared-subset-grouping",
        "56f548b46bd2fb894e399086060ec37db2a94e15441172d1c3d68fad2ad82ae8",
        "672a123786c96a4aeac141eb4f2da90544b36a33",
        "3868541c6cfcfe0a266c55d1814f60f62d3c790e",
        "322-measured-shared-subset-grouping", 2, 5164,
        "26bc677fd10e374e5e755b16c4297d261840d508eaa5550e283321426a97b0d3",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/complete-membership-markers",
        "e1913d4aeea35c2702aba9df3726ef19887859ddddb575340842258422b3727e",
        "843950f153a622e8fcbe79476c179a4e689035be",
        "3971027dfbfe62af2dcaa1bd0f8d02759d5fbff8",
        "324-measured-complete-membership-markers", 2, 5180,
        "14f8266f384203a04daa52d8b8941b6764d3fbe535c488d254973fcbc0b7ede0",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/ordered-distinct-groups",
        "e03b2a64f236befd3ae0ae9cf61f316705a6b0c83a348f075cc77865a87676dc",
        "ca78a8e0365be038fa79a00990ea2793ae41b43f",
        "f293cacb0b1489089956ea025b801c4290eff1ac",
        "326-measured-ordered-distinct-groups", 2, 5184,
        "755acfe2135115d1ae8a27e90a3c568e115f890df7b148dbacc8af3cbbcabf6e",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="a2ef02433d9b004d72a019411f215c1bb156d6f8dfa0c6ace5fa9d93b3809ab9",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/shared-file-bounds",
        "15a7eb4538c1f6f8542ed3e5be6cf6b6c754c4f0ea5fdafa2bee42755071fd9a",
        "e67de7987374a5caa4dd664c087b8ba760ea0cf3",
        "a4c3e89a4676b0caeee034b51f6bc98a56a5f815",
        "328-measured-shared-read-bounds", 2, 5187,
        "e917e3728261a96c99822d4ad4de0aa158958c763af26cfec65aa7d9a14599bc",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/whole-partition-workers",
        "1ebab2bf5efbbabc14f6dbed1320a2f5a77e258d1fd2559085d691c239789bfe",
        "b45052f395ec9129721f45591c1a83cc0b7cd25d",
        "457c0684a87dce9733dbb727d27ec7b219999217",
        "330-measured-partition-workers", 2, 5187,
        "3269ee89534a72e2504e8b08de59be8f4a54c220c7c85eba65a80c51456a4ede",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/deferred-python-owners",
        "3f23a9e5693955b3c5f8a50f5c86e83f93e71c80fd5150edc524949b1e3a0123",
        "ad04a30c96dc5e2297ebf7dc5129e08271ff9f58",
        "2a9b3927ee084bde7263000443980e4ab64c8320",
        "332-measured-python-workflow-declarations", 2, 5187,
        "95ca668cf4d1ece0ec6f730acd3b3cbe05e79fd8c23f0e20630b2dafae606fdd",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="drop",
        public_tests=557,
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/compact-resident-ranks",
        "60432959ccbfc9f969cb6f6ceabcc4f7e33d128d5fe051bd9c01fc37d28b5c7e",
        "7e32ae44692249862819409c2919386ef499a38b",
        "947a6ed178c3eb2c86763479001ff886a67e16d3",
        "334-measured-compact-resident-ranks", 2, 5190,
        "1eca2c2c6bb2ff8ba3946f697e965cd1e77a51478be7a5d233f9d79445c2f165",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/footer-reservations",
        "46d59e05a6d4f110308d45f0e377b09297764ebd724b474abf5f7a600f8c5be1",
        "af15fc7593741752046a816ce9cb63f517005def",
        "ec7dd1542fa2275af0bebd5390b4dc0f4385a175",
        "336-measured-footer-reservations", 2, 5191,
        "bf42b86fcdd5acac3f7f42d2e7112bd9c54892c7c5872fd3fe1799521236e999",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/range-prefixes",
        "3962a1bbe99258bac2e4a4e44af0ceef6a2fe2eb92a9f81fe70fe7b7b4639a0e",
        "43a167c2700de5c00386e45d3ddd4c4992cc597b",
        "5fc2b1dc9cec64578df350eec23d412608fc61ae",
        "338-measured-range-prefixes", 2, 5192,
        "1c70bb80f114a980727871c7dcfb864ee85882d1bacc0812ff59314784a86f29",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/compact-partition-scatter",
        "0a2433ea29b0f6f39388352ad7df12ac9bcac4e9f3be58c22865d92a9a6b8338",
        "30e35f782cf58d1c5af46834da9ab38985c699f3",
        "c1fd1efbc412e1fe33d8a39de867d1ed62e20391",
        "340-measured-compact-scatter", 2, 5194,
        "6d5902348f01eb2d60d6d14dba40e2f04c08f81cba80e5360a8ebae142faeb33",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/optional-client-operations",
        "c368708f1689b1e199edd1611593c2a3d37dd82cb9e6432815f9b75125dff895",
        "694f94b8e8d20cf9588f5fc91ab52ace3ad8e752",
        "43a35703ae09d4f8c56723bc211c34c120255636",
        "342-measured-optional-client", 2, 5192,
        "499de9fd97a9d878ebcb71839694d097093b124d08c25a42ced75176a611bbc8",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="drop",
        public_tests=491,
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/borrowed-inline-inputs",
        "5ded44a67cd11273117e9184cb7462e2ebc630a01460d32fdb80862eb02ac7a1",
        "74c0ffa08239c5ce252016c0f71310dfa35f295f",
        "af486f7463500b54078bc8ebfff81981f6a70fd1",
        "346-measured-borrowed-identity", 2, 5195,
        "cfcd08a15102883dd8ea733480f9bc635491acf1de37946c8f39fc31734d6ce3",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/compressed-text-mask",
        "e27aae46fc5be2977c8835ba67301410cfbf1c4e7fff2b4194ed1c7d3784774f",
        "37af0d3b72a44672330cfa24457f6a28a1c6c674",
        "f856517a276296b816ad00b20216a53f2cf7f1d7",
        "350-measured-compressed-mask", 2, 5199,
        "10992eabd05c269b545bec7b5e2a8be6cdbc65a3593241c6eb44638cb9d570af",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/selected-offset-runs",
        "96be31bb4433fb805e5802e804ed8268cc90f6ad5245da921d132922a6ff0817",
        "98a08a5cb33b09cd407425da4bcfd799d7eb9eba",
        "20d6f96652e538d287dde621fc66a04859e57f9d",
        "352-measured-selected-offset-runs", 2, 5197,
        "5a54f2e65ca74c01e658696918af028272660becf3c3a2f4d9cff2cf7bfce0ca",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/first-count-domain",
        "a2a8e1bd811b9d1a028d201c726db67cdb50f05f748b659a7af3a8c5eb8639b6",
        "d285bbcf0f359273e0c21937f60c384a01ac84e5",
        "5f9a4a1498daffd0fe63f274c8ffc63ec475c59d",
        "354-measured-first-count-domain", 2, 5201,
        "d604dc16f9839f60088820e3dfbd8884f5cec90770237ce337a818bbb26e822e",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/boolean-key-directories",
        "dd6565b3ffcc8087020a3eb24fb3cb06ad685ec1f166c38e7013a0135b2a1893",
        "ee645c2bb5cb66e5a0468f143867d24b9b009378",
        "8e923c1ae97cb4e0c4a17c4e18dddce66d9b1254",
        "356-measured-boolean-keys", 2, 5204,
        "0dfbe851736ae1163f42599e409302a848e86d126fe042a42e92358d4a4a9591",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/bound-integer-group-keys",
        "5cddf4a48a83a019985c09d6ed4f37488d8e5ffe123a04dddcec6831dff49392",
        "7cb1cff2a9b66078cf279c5fe1fa4f6c8c64e55c",
        "80c0c1b5bd092ea4f9afe30fd054f5bd2526ab9c",
        "360-measured-bound-integer-group-keys", 2, 5206,
        "09c1cb22d58868ac85355b7a4bd2c4bf450292a1ee239c45624bcead021172c4",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/checked-integer-extents",
        "62fcab077e2734c475ef0ea9345e5e1cc085964c07761bb19ac55ac03672b526",
        "1e9262d897afcbe3672521bfec1bcbc1d1b03577",
        "d579971cce3c1e478fd7c1dc6141b9e510f159d5",
        "362-measured-checked-integer-extents", 2, 5210,
        "74886ac0b6f69c3a08401ae15e32353a74c7508b9da09aab4738ffb51d734646",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/checked-text-chunks",
        "d249489edff634dd54fc5e5e998122eb68536d4a316e46c0ebe9f3f75225d9bc",
        "e298c1a7c6b426115ee4ea4d948eed1a8cc56046",
        "c7e820e79cc94d7e922ae0b6740f25634d110279",
        "364-measured-checked-text-references", 2, 5212,
        "4a1984168ac516dead69dfc1d2d998924edbaeaae9b1bed1b7ee8e51db453075",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/native-domain-proofs",
        "78ada854ab450672d528865404aa740b0d0c6a89c4fcc6a36142d89f99d20c47",
        "4cfb042b7698e327d1346eb40aef961b020cbb00",
        "4bb161e57aae8029b856531a68041e5ec01dfd08",
        "366-measured-native-domain-proofs", 2, 5208,
        "9e8a408dcfa0c563cb161121e9d909ade055c626c6e0d695b52514af905abf80",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/borrowed-frame-observations",
        "3caca508e1bd34f42b569f9d6a31b7e7931b87301a0f1d5aa4fbe9d047d19be0",
        "4b09bd8cfec9f952aec4ea365b06c3d284424f98",
        "24e29a576761b1be09ff856def4ecee1a47d2c2f",
        "368-measured-borrowed-frame-observations", 2, 5209,
        "bbeec58db3d032e3ea575c352589e375013992d27a4dde912bb702233e7c7296",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/validated-ordering-keys",
        "add8550032dc937e8b18189f35f59dda7ed04d1aaffacbc536ea31a006bc62f1",
        "1395a19c7cafa54de1598d85a1da8868e2544cea",
        "c529e339962e81fdc077003d7ccd9caa860cdbdb",
        "370-measured-validated-order-keys", 2, 5213,
        "99e3f2428bf34379d331ee1ea9b2e5c9dbd867a36e630125bdc852b4dc94516c",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/ordered-report-fields",
        "acf55181361b2cbc9dbd2f720fbed7a666435a74c1df8eee34a59d7fd77324b1",
        "d53cce368203642251a09e8bf75140e793efb640",
        "1d2947c3c714d5ddeb35f4cb64cb3d390275a93f",
        "372-measured-ordered-report-fields", 2, 5208,
        "694980b3eaebecdcf02680e2eb1658708c2780c7c7d2723500c0052e8e177c80",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="d351e4659f65b86168b527b432c0872b76a0dbf18dcf4b0681890db7b7f484f9",
        disposition="drop",
        cli_tests=1694,
        workspace_tests=3429,
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/adjacent-bindings",
        "e6e0bb9e202e187e22a233032bb0310bc3e75ad3425b86e1bfaee7e17695a365",
        "7830f69f9ac6843a9fbc776e84f16dabc2cce562",
        "2a726a0f7cf2a7601e5f7036a34f030c8b351e85",
        "374-measured-adjacent-bindings", 2, 5208,
        "0c9947474c6399cad452f1be560bf44bedee7c83323143f13d4a8bb93ff279aa",
        installed_tests=623,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="8bb7134d68156e6e2284eb56f32490399fbc5c85ec93edf8221c3cb6104fa3d7",
        disposition="drop",
        public_tests=478,
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/required-field-counts",
        "7e8a82a265a3bc549f46dbaf9ffb6e6c6872671b10ddf8b28f259f552f7d1a27",
        "aea1a66f0dea988da21e4cfa637f74d441b0f34d",
        "9b14cff925aa68815f13f8533fa53022d08163cf",
        "376-measured-proven-row-counts", 2, 5216,
        "b845d700239b53d4ae5751a347a72ed16878925266ab7e987110eebca3c8f589",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="3708defc836426750c3c7008b198275f71d02207104a4ee8228e9bbf61440fce",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/matched-input-positions",
        "50039f49a6e95174939906439592152a22e1f0a97c702e7ee9d12858fcdafa0b",
        "42d4819a64e468fea37958306aa17ad61cf1e2b3",
        "f7ef6d811f545ca531e427595ab5de646964abe6",
        "378-measured-matched-input-positions", 2, 5210,
        "4ad96fb40bd342ed4c960fb4be36b96c66904ea4fede060317c1de446dd1ffc9",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="90465cf039c93976ed3c3c0a5b2899a81ea0e29f5e8937f28c1c20ebc0032120",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/selected-onpair-text",
        "b7a35b4a12e296f5516ce9e8867c56d62ea4d48bfa9e3f31389a2939941ff7b7",
        "e172dedd19d04698fa31c0f9cf423bebdb7f6518",
        "dd938c1d6c2aaff3c65f8812b5218795eeb6dd50",
        "380-measured-selected-text-validation", 2, 5214,
        "41db95a02ae27bf508e5436e692d7c5d6de9a1b5148e4b43846a7f50793b0a3b",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="127ea61110f82c2bd6ddc6ea2820d1e32ce0ffdca2d0b8805cb4d6efa2a47b40",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/shared-file-group-count",
        "1ecb7a480478a44786d787ad1e4d5fc350fa3e286c7089bb026e80ebe4750e76",
        "739ac8a3b57dbd0cb554fb2356aa980a94bc3cea",
        "81539e22cbad2ded73536c3043b44b0275651738",
        "382-measured-ranked-group-count", 2, 5210,
        "2997080e0ad327cc73e2f1873e5fe1070b79a6a8861e4bd7471040bd31d938f3",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="969f289ab5a31bf52212d21911a6485a7cf674664fa1a0736970385985411255",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/window-ranks",
        "07a544036d7b7fa0fa87b6504419f1abf82964a7019b84995278123080a4134f",
        "5c387bc54e96da8b18c4ec86892b82b79f1e7c5f",
        "80790c9e52955e30780bda50a54e8268b8aefbe3",
        "384-measured-window-ranks", 2, 5213,
        "a9f249f6bf15bf46dee8fbd89e398e54236e6a01b3d529adcf7cdd566d43755f",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="874b24b1c561411dfe1e8288b2765f83f852395f4506b7f11349ce23510db2cb",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/retained-ipc-headers",
        "d267be6242b2d6f3b96e558b06a56e86cb45fd2eed1494103e84abb67e635074",
        "6ce69565f95c9d62ac800c62c7139c0ee6e22f03",
        "24b0cd7071fc693fd6e5e3a9307567685c6ba8ce",
        "386-measured-retained-ipc-headers", 2, 5211,
        "c35638dcfbfb195dae37b963a02edb914f321adca18254d24ee4d6ebf45c88a6",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="d886be1340bb1e56d924f5ad5cbfb981bb1fde8169ca2e0d09f1e33b88eadae1",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/character-thresholds",
        "3a0268967d647177392b324afbef4b80e732c51cecda3852010b9966e3ab5b57",
        "9ead60be0a6b13442e376cdcc7f77d7254d4cab5",
        "d5a1bdb5e8352153852e0d4d8be1de5f92e80fa2",
        "388-measured-character-thresholds", 2, 5214,
        "37d2261037cbacb3d61d958121fc70a71bf3443b18d1ec7a11ae331b754ed490",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="b0568b10631fab7d149f646788e31c4b47362fc75c2718a20f7dd46d06c1c92e",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/ranked-window-domains",
        "8ba5fe3dd2a6e1f2ee6b66e0d2fcd8f66a12d182969073dc5f9d8c58be409f76",
        "c260bf18408935261126cf060eca621ee92d51c1",
        "1fb6cabe577091e002173eaadab0763118d04245",
        "408-measured-ranked-window-domains", 2, 5215,
        "686f836cd9f479bb9fc2e2a493a25dd8828b76ee37ab7e02d2c747a33ec7e629",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="04e7ca19c3228ac8b0e089672b8b5a36e06a2cecdeafa98c3ee7c56088389760",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/bound-lookup-truth",
        "45ed713af89e4e1721173f2408a8981f88955a6b9d009a89d001ae7f99cec931",
        "74f74553cf76fd09bd4e608675df0926da799d8c",
        "8400d378e419772e066e71961c328a7cabc14d3d",
        "412-measured-bound-lookup-truth", 2, 5210,
        "5a353bc6d329d8f6aa8b55667a58adb1b16475300d7cf38220dbf43523c42d8e",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="9610b934ae29b9e0535fc3ae80e8c83f3ade2a717d9cd8aaaa0fde07ebfee577",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/shared-navigation-domains",
        "70d1fde569935cf25b0f181b1b3002d67649f5a5bf23b66b1baa10ed060b12d7",
        "f1624d5b5bd118ab676b40cdf293cb41b8807c17",
        "b74228f1f80149bc7989681706392d8739851b12",
        "413-measured-shared-navigation-domains", 2, 5215,
        "ee008076308ef084f230b095937a47ae6935414a278a7c0a5bd15aa09d74269e",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="b85bec1da9bbad51a8bfc20e0c0bf94ad7cd754953747b8e2323e97130e9c3eb",
        public_clocks="8ab1a1900aa27110d247eea0a6eaf48bbdff599a7d8dc2d7f7537e589a8306df",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/exact-contributions",
        "080eed56bb441fc935d4076f570fc11d7465f6aa11849b86e68087e5c16e0b22",
        "635c406346a7800d6d288855e122ec46f9e4a878",
        "16035158511c4226843dc6b79ca3d2506c59164d",
        "414-measured-exact-contributions", 2, 5211,
        "cfa79529c5ae4b79ad0f354358e902af828e2292596ff364c03c4bcb7e6164ed",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="e819700e4922cf413ae13664f711821dc3b8bdadc7b4ba89d80e3f5fe96ddcbe",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/dedicated-group-state",
        "2648b8c943d4f56ac4a6ff18fa173258f42fb7ec53c363570424a57be8639836",
        "851ba34d96dcf1dad7d65eaf6c6367b68d32195f",
        "9652406b7bfcacc44b14d463d646a9de645495ee",
        "416-measured-dedicated-group-state", 2, 5212,
        "674e1e6209e8b2ae9cdd33f4ee22b5d54f2c4680817919f4a00a17ae719e236b",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="08b9bb2f0f17f2fd73c01e2aa5650b724457de69b24169a1d9494c02005f9191",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/filtered-set-bits",
        "781a5d8805dd80e9eadad85ad6b1c866d6ce49ec74b228a4810caba82ae01594",
        "4ea777207fc863cd7f471e186574d589e3cc5382",
        "9ee8ecc43dcc4f2d0d4f8f3076609fe47a5bb12b",
        "418-measured-filtered-set-bits", 2, 5213,
        "2731f1f79639a285b238df0c7d68559285d20990adbcff79dbf0b38fad7af49c",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="8a1783ba9ecfc64575b2cade99a8502f1e0a2ca5aff56b9bee84279bcaaa831d",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/repeated-build-labels",
        "9c5ac788dd55f8404466a5844d304104485fc88bc53e9ad9b34be3a1bb259bdc",
        "710cbe8cda1e4bef0c8a4ccc42e13743222e14db",
        "d87bb9014d871be2128b927c9332f9fb5123e8d4",
        "420-measured-repeated-build-labels", 2, 5215,
        "15e56f332ab4da4412ede4358a61743cd573f6799fe1f892742efc19281d8ebd",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="465f5c0a8689b320b7dd38a79eb0c8f35a757bcaf7e35b4cb2a52ceac12b7747",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/ranked-partition-boundaries",
        "0c9fac4ec01d55919fdd54ac4b16097be370fcdfe2658fb9549ed22b00c5a179",
        "9d3dc53defc5e3617b84d97828228896b12bf915",
        "9bb45e03a2fa1669aa7c0242579466352a2ef1e5",
        "422-measured-ranked-partition-boundaries", 2, 5213,
        "b632a41076c44ae56fbb9f9ac75846a060bfe599eee016eec82d9ce0ba925163",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="534a85700077e20e4741b39ec03c8cd65f42ac4b748fc0cf49f99edd0eb54ad1",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/stable-integer-order",
        "9e3a4782099a7c615fc2f8583fd537daea13c6b88ef9bcf91d4f9a09d1a928ef",
        "a4f0bc8a8fc852308ae35d413a6774ac8c036cbb",
        "d281858d60ee3a4d935b217880f60bf83e79abca",
        "424-measured-stable-integer-order", 2, 5217,
        "a96e4df69807c4f4ad764d3d0bb4bf0353d3adf29eef980455803ca4a44b184b",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="9dc8105b6601feab9bcf001c52cf03e9ce4437b5fcc8d270a2463569d80b3f08",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/shared-token-directory",
        "1028ed8c700b70feab07e15bf25512e5a9d17c2359ead08afd15fd62a8439c97",
        "276bc8ff8e2567691fee5a1e36a1fa75ec142197",
        "a3443793b955bab6e52cc30585b6906df6cb0867",
        "426-measured-shared-token-directory", 2, 5222,
        "d5b616cd336249604f2951a398cfc3c5b07538ab41c181bbeabb989446ad3703",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="712c3e16816f4ee6a7cbe2a38443e2c070ab34c1d6efb9e66f6c5ea791b6b27e",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/matched-group-contributions",
        "cd1e9dff44368918e0d026ff97f5283cccf5440aa550e79521ab921ee3d29639",
        "80b18fae22e273a33fb141c05f4455e505dead94",
        "67799c500723ed57f6b209094231f5a0897ff0a4",
        "428-measured-matched-group-contributions", 2, 5224,
        "4fa15938551c7464f029afa165d60d2a31aef35fa9f04bcdbc3b0dea3940f350",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="426d111f66032e6080f4dc253a124a4d6c61afab5b1567fac7e0056d6c4021be",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/ordered-rolling-frames",
        "e66a1a3ce49fa47436c1528369a2aa0010f75ad47933fa5be6e1ea713c067ae4",
        "d7ae065aa17db243dd26c0d156213aef092f7153",
        "94441706977fd54fcee0b801bb1f74c3fc9aeac7",
        "430-measured-ordered-rolling-frames", 2, 5223,
        "729e39993f2345c0ad4192e066afcc94d06f0797c937e7bdbff86d760a7edc9f",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="e623023ff9a02be2998f676e0150fa0a17e5435d8c30aefbd55b7108cd130672",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/terminal-count-ownership",
        "88cc7e4c201833a1b1f1452ef4fe8534c7e201fb5c9a09888f155cc47604b193",
        "b9ef75679f87e79fe159b7a491be336f0c1871d7",
        "93ae77399901bc37c0021c684c4eb44a2cd9d555",
        "432-measured-terminal-count-ownership", 2, 5226,
        "d1a79cdb15914c1bb10d13ddb84d2ef23c7f83daaa2123a45c67951ca96d9ede",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="785bf42867e468c3022726aa8f61bd282ea942f208d4ef16d9fde6a953571ab2",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/compound-key-directory",
        "de76f3dc348b8668f4373a452c18afec3149976173e6dc06fc2e595428014110",
        "4586b405aa1f71b2a783b530badb43718b16e79a",
        "707a6f25a0aa52b09cfe9ac9692660f90afd3756",
        "434-measured-compound-key-directory", 2, 5228,
        "cfcad098f872107809a3e8b17270ae27a97608192d671b8f050b8c67029571be",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="e96e5b1ebe50d292551cd2ebee23aa2f64da02669c353d141a4e10626cc54682",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/verified-integer-steps",
        "e077f74a619eccf1fd0d36c5108f519d61d4c38eea105b528817e5fd29f1ea95",
        "80ed170900732f5ec51690a1f407f4fbdb106001",
        "fad08e6699cc45122a26e099444821565c192203",
        "436-measured-verified-integer-steps", 2, 5229,
        "b742e3dadcd09340a95308e1804a6d8ee963e35ec84750384e9e7f3ae9540243",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="3b01b889bcd955747936540a148ac0c00d5b9dddc915f153d38c11ff79bba4f6",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/promoted-grouped-moments",
        "873a1f5fb6800d2ce702bb8695bbf3a3a6b01265cd76436250104ae572631720",
        "00cb0f9e74aa99b37a45506a7946b69013b2bb0b",
        "fa77c4c39a69f877345489a854cc7c1384267501",
        "438-measured-promoted-grouped-moments", 2, 5229,
        "b9a76c1fe74ed2b7c964528d0d8b68d5ddb98f6dca0e8bb5bd12b1ed0b8b6303",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="7687ce9bff438a6652c23b1c014a75b41f7c365d034c89c98f1e5df67212c953",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/total-ordered-projection",
        "383b728728ad28ec15ed3c11152b627877d5c44a96a589d0ebda66e1bc40025c",
        "562d93ef3379d5b48e54691446da9e766916ab84",
        "6ef0be66d0808ced5237aaef51df22fd2f0108f2",
        "440-measured-total-ordered-projection", 2, 5228,
        "b09a1dae87e1a702488e79a8bb9c0b812b3fc77cb5c15ca7593915ddf940c219",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="74cbe0a8595452b751ed2ae8e355de38d131c25d1e057da19619ae29764cc05a",
        public_clocks="a0ec52d33de6eb0bfec2c303845890493c050ae28104ae58a4b8395d1e442ca2",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/dictionary-count-frequencies",
        "efb5e4118b8b6114a3ebff29403e4cbebf057180f9af5d0ce1fff98867f96181",
        "693de6cfbc28136dbea5e4db01819cb549718136",
        "a364443ac163988a5881da01ad8e9e1e819d8431",
        "442-measured-dictionary-count-frequencies", 2, 5228,
        "2279d0b4cf5df63e967b9b8cb37da11c47500eaf98317fb9a2952cbedd0ce233",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="e0e5f718462a4c99f6b499b16508be954870e17defcaf8bf053c3e49816c3411",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/dense-quantile-intervals",
        "df2bab7710d3a0153fff6030bdaa05304650e577fb57e170dd3dde9269bd1429",
        "9a1d7e3d47d690a56c183b4e64db9b652e2b333c",
        "1773eba62ecea48b54c5f1c9ca601002bf9780f3",
        "444-measured-dense-quantile-intervals", 2, 5229,
        "affead2f245e735d82ecb1f5e1d914daa74d982c38f1b65e978628be863d15f6",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="a5ed2dba9d296a1acfc31588b6249d9155218c8a8641362bfeb1adf0c1020aab",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/filtered-union-count",
        "cb534def243ea3369e5699fa815cbc81d88e27002d073fa25cbf0fe6cef703fa",
        "a47a25567e34bfbeeaab1cd2b4d9de12b347d5ad",
        "a4e5d5649ca9b9cbf78f99a7347221128793720b",
        "446-measured-filtered-union-count", 2, 5231,
        "0474cede50d47aad3875a75f877f7a81312cd7ac0da236e07e912fe1229a3793",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="231d031788e7be20e6ddcb417b78b72deb2bc630c7334c09bc2f3357f73fd682",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/grouped-list-spans",
        "1ab601a9a60b941283a3a20b2eea6d6fceed7c431ce74a2d4a9d44e7ab2fc2d8",
        "4e69867050397a8a0033e93387e32e8d713c3008",
        "387c8dcb1782df645863fa3c11599c3662a6ca46",
        "448-measured-grouped-list-spans", 2, 5232,
        "1b8d663be986763482302da340dd4753136e9a3a589e3769c6442f4474813750",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="caf2c6ca5f22395f5d7fc0c8c0a2a16f3f6a393dd47b7e292260d9d4ee1c5167",
        disposition="ship",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/retained-count-selection",
        "4a392e254b4416f6d7f85159e7db26e12bfbfaa97106ab375a3da81175569f66",
        "a4dae0b4f78e42cc9da9f610ebd1ff3136420e0f",
        "6ae9c722885eaaee9c5bb55e64bb2fcf4f887652",
        "452-measured-retained-count-selection", 2, 5235,
        "b72e5f4473fb2e3f7c3ba281d997951fb6ebfdab388b5f67bd119cb75af9f029",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="773549f05cd6fd4d1aa610b59241fd6706dae500db39a2e9b94c5ad7138d477e",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/winner-byte-lengths",
        "d22a2322f5229954de4eeaddca94fcdb3ac9777baa5dacfed5e4c0e23812df7b",
        "ec18c408fe4926ec8718ef5cd383e3a94fb2c57e",
        "09e6f2e7c87ddc5fd85bb679f5fa86f5b6664dbe",
        "454-measured-winner-byte-lengths", 2, 5235,
        "b28b41b93d90ad3b43efbd2672eb2278adf993ddf044b6b88f277610192322a6",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="9d0b96b7dd0cf027f2f8e3882151bccad450b2ba4921f67f392dd422fbbe7b54",
        public_clocks="9ab5f8a26a6f9e251df6b1f60c65370630bacf2b0d2634bcb2e8a170498817c3",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/bounded-calendar-projection",
        "a730e6f0fe56c4895fe7cc24fa628fe995a5b06f7e5d878ef5541e1b4e87059e",
        "4cce95f2da78dd2f42491ebe00f80df6e1a16698",
        "fafc8c5898a468440dd141abf69628dfeaeec71c",
        "482-measured-bounded-calendar-projection", 2, 5234,
        "06e4c65aa1c53e9e5f89a242edcc4edaab89be05daa024b63c2145ef12c18aa3",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="ee7211d6c4f61005f385b8c72bc795ab6ec920a0e0fd11daa5cb8703d05ced84",
        public_clocks="ed06bdd6d2ecddeb3c1fdf9b400a7468d6cbbe178432ab5b8e4db81652ddf92a",
        disposition="drop",
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/shared-frame-declarations",
        "16a196d6d32c622ca186870a2eb80b5457145f0d7869d887d49516de8db81d94",
        "c80b6e2dd826fb18ec1ea13c6bee094b3277c315",
        "91ffb52ce2e400b63e3b0e6f93e1672c342a2edb",
        "488-measured-shared-frame-declarations", 2, 5232,
        "3e3df6fc585d3761c9a3eefff75ea07ccbe291aa999d17b46f0c57739784bfb1",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="108d33ba9d3bda4a247b8b9965adc05680cbddad8680c494d8ac341fe889b7d1",
        disposition="first-use",
        public_tests=558,
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/incremental-order-retention",
        "144f10f9ff0aab2b738065f09b55ed8dc88fd766cd2d062321d2ef6a49e98721",
        "6321b06ba91109b0926007a3f88d8787a59c2572",
        "2b6e7cc21e5efd9cf7ad986ac35ae8d0fc2e7c9e",
        "492-measured-incremental-order-retention", 2, 5235,
        "fc56c59472a40b648f8d2fb2ddbdbc32be1ef2e471eae4d653507f2c5ff9f379",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="0f292f7b3fe036efbf6d7dc2ca12416e543347e0900b9dabca45896a7384ee96",
        public_clocks="dc1db8b3d060d68322f9a556eb8f8f99d13bf550f8171343039b98f2867490f4",
        disposition="drop",
        public_tests=558,
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/deferred-client-methods",
        "447e9c88e5428da45981722b2c09c9f4c2174487ed1d3aed4668e81e5e8aa723",
        "795b6234e066ffe10ab87f00d45e14127743a52f",
        "a305613369c6131306c1fb0c25d73cd8f7789931",
        "512-measured-deferred-client-methods", 2, 5232,
        "67c3bf63c26900aba0e4ab6bab89bc82d74c5af19ec9e1e5d73b1ef0af8ade5d",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="3901ea81579d8c0ade9f7b58ce0ad09dae27ff0b68842153f3409d7f204d4ad1",
        disposition="first-use",
        public_tests=561,
    ),
    Snapshot(
        "native-requests-source-reuse-2026-12-16/typed-declaration-owners",
        "252b4592ac7984a507e0189bca80ddff2dd03f1e92e0c529e4749ddc41007583",
        "d076cefa1ee3cede8565508efa1da4964d6edefb",
        "2e2b15233effb21f4de93e6b160b62ca69c89992",
        "518-measured-typed-declaration-owners", 2, 5232,
        "bbf9a681258df88e185b9a647415e569a700ab6b6c4312dd3276ffcc3e3f6211",
        installed_tests=621,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="30db799adac4b8536fc50819899de3d019de90eb91258e78a1f5f0cc448a6528",
        public_clocks="89a62a0586bbf3de3432fe1d2f2a871a0fae239e1659d5589ddd1561463ed376",
        disposition="workflow",
        public_tests=566,
    ),
)
PRIOR_VERIFIER = "29c8d95ea8ac9cc1450c4e36b150e74649db00a757425c7a6141feec7dd1f06b"


# Revision -> paired lifecycle identity, module counts and faster setup count.
FIRST_USE = "c80b6e2dd826fb18ec1ea13c6bee094b3277c315"
# The complete-workflow decision starts here. Earlier rules remain reproducible.
WORKFLOW_START = "d076cefa1ee3cede8565508efa1da4964d6edefb"
SETUP_WINS = {
    "795b6234e066ffe10ab87f00d45e14127743a52f",
}
# Measured pair counts for clean source imports. The two earlier client
# experiments use their original lifecycle receipts below.
FRESH_SETUP = {
    "d076cefa1ee3cede8565508efa1da4964d6edefb": (453, 466),
    "795b6234e066ffe10ab87f00d45e14127743a52f": (458, 483),
    FIRST_USE: (447, 450),
}
DECLARATION_TRIALS = {
    "d076cefa1ee3cede8565508efa1da4964d6edefb": (
        "c14c060215b5ee44a54de30c4d6fb1fc753c3b03ad483f7f7097538c1428e34b",
        74, 83, 18, 458,
    ),
    "795b6234e066ffe10ab87f00d45e14127743a52f": (
        "7c8f4bd7b88b7a0506bb8fc58bf7e942d9bd156397e7ad4842dbb3e3cc425689",
        66, 74, 14, 459,
    ),
    "c80b6e2dd826fb18ec1ea13c6bee094b3277c315": (
        "09b06c398013d975dbc93985e8933aa8296130458d1420ffc88a56479ecd5fcc",
        56, 66, 14, 459,
    ),
    "ad04a30c96dc5e2297ebf7dc5129e08271ff9f58": (
        "f4f2a17caff30ca28767dbdc2dccf1598e06fc856b7b8db6f3c40b5d54887f35",
        56, 61, 10, 459,
    ),
    "694f94b8e8d20cf9588f5fc91ab52ace3ad8e752": (
        "d35944f94d1e67c7501e60fcc75254ead0f459bf2a384136754c9a642f8da517",
        56, 57, 7, 459,
    ),
}


def previous():
    path = PRIOR / "verify.py"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == PRIOR_VERIFIER
    # Reuse the sealed checks on all earlier manifests, including the two
    # original failures. No runner, native bindings or external engine imports.
    prior = runpy.run_path(str(path))
    rows, work = prior["observations"]()
    prior["check_work"](rows, work)
    return prior, rows, [w for w in work if w["side"] == "current"]


def observations(read, snapshot, baseline, baseline_digest, old):
    folder = ROOT / snapshot.directory
    current = read(folder, "requests.json", snapshot.manifest)
    assert current["schema"] == "native_requests_integrated.v2"
    assert current["current"]["revision"] == snapshot.revision
    assert current["tree"] == snapshot.tree
    assert current["prior_requests_sha256"] == baseline_digest
    assert current["prior_revision"] == baseline["current"]["revision"]
    assert current["prior_observations_sha256"] == baseline["observations_sha256"]
    for key in ("environment", "limits", "procedure"):
        assert current[key] == baseline[key], key
    for key in ("binary", "library"):
        same = current["current"]["runtime_sha256"][key] == baseline["current"]["runtime_sha256"][key]
        if snapshot.revision == "7830f69f9ac6843a9fbc776e84f16dabc2cce562" and key == "binary":
            # Adjacent DataFrame declarations change the extension alone.
            assert same and current["current"]["runtime_sha256"][key] == (
                "702a384b6f84f0e0de75437daf5c18120f735c94b2271a43dca555439f5df429"
            )
        else:
            assert same == (snapshot.revision in DECLARATION_TRIALS)
    checks = current["checks"]
    assert checks["mode"] == "local_integration" and not checks["competitive_claim"]
    assert checks["main_base"] == current["prior_revision"]
    assert len(checks["component_heads"]) == snapshot.components
    assert checks["component_heads"][snapshot.final_component] == current["current"]["revision"]
    is_trial = snapshot.directory.startswith((
        "native-requests-operator-trials-2026-12-16/",
        "native-requests-source-reuse-2026-12-16/",
    ))
    assert (snapshot.disposition is not None) == is_trial
    if is_trial:
        assert snapshot.disposition in {"repair", "ship", "drop", "first-use", "workflow"}
        assert (snapshot.disposition == "first-use") == (snapshot.revision == FIRST_USE or snapshot.revision in SETUP_WINS)
        assert snapshot.operator_work and snapshot.surfaces
        if snapshot.revision in FRESH_SETUP:
            assert snapshot.public_clocks
        assert snapshot.components == len(set(checks["component_heads"].values())) == 2
        assert set(checks["component_heads"].values()) == {current["prior_revision"], snapshot.revision}
        assert checks["public_tests"] == snapshot.public_tests and checks["workspace_tests"] == snapshot.workspace_tests
        assert checks["cli_tests"] == snapshot.cli_tests and checks["cli_ignored"] == 3
    assert checks["native_inventory"] == snapshot.inventory and checks["native_ignored"] == 42
    assert checks["unmodified_reference_checks"] == 153 and checks["installed_tests"] == snapshot.installed_tests
    rows = read(folder, "observations.csv", current["observations_sha256"])
    assert Counter(r["role"] for r in rows) == dict(matched=318, prepared=159, interface=12)
    slots = [int(r["seq"]) for r in rows]
    partners = [int(r["polars_saved_seq"]) for r in rows if r["role"] == "matched"]
    assert sorted(slots + partners) == list(range(807))
    assert len({r["current_packet_sha256"] for r in rows}) == 489
    identity = "seq role profile format family query surface rows polars_saved_seq polars_collect_s".split()
    for prev, row in zip(old, rows, strict=True):
        assert all(row[k] == prev[k] for k in identity), row["seq"]
        assert row["current_status"] == "passed"
        assert len(bytes.fromhex(row["current_packet_sha256"])) == 32
        assert row["current_packet_sha256"] != prev["current_packet_sha256"]
        for clock in ("engine_s", "collect_s"):
            assert Decimal(prev["current_" + clock]) == Decimal(row["prior_" + clock]) > 0
        engine = Decimal(row["current_engine_s"])
        collect = Decimal(row["current_collect_s"])
        assert 0 < engine <= collect and collect.is_finite()
        assert engine * 10**9 == int(engine * 10**9)
        assert bool(row["fact_projected_field_count"]) == bool(prev["fact_projected_field_count"])
    return current, rows, read(folder, "work.csv", current["work_sha256"])


def workflow_improved(changes):
    """Use the complete workflow once per request, including the twelve controls."""
    total = changes["all"]
    assert total.count == 489
    assert total.delta[5] == sum(changes[role].delta[5] for role in ("matched", "prepared", "interface"))
    return total.delta[5] < 0


def setup_improved(changes):
    """Replay the earlier decision for the deferred client methods."""
    return all(changes[role].delta[index] < 0
               for role in ("matched", "prepared")
               for index in (0, 1, 5))  # Setup, engine, complete workflow.


def check_declarations(read, folder, baseline, current, old, rows, retained_records, records, changes):
    """Account for a Python-only change without treating setup as engine time."""
    revision = current["current"]["revision"]
    pin, prior_files, current_files, changed, faster = DECLARATION_TRIALS[revision]
    identity = read(folder, "python-identity.json", pin)
    if revision == "694f94b8e8d20cf9588f5fc91ab52ace3ad8e752":
        assert identity["native_sha256"] == current["current"]["runtime_sha256"]
        cache = read(folder, "bytecode.json",
                     "15ecaf1a68d4b68ce5e9c80fb6e435a50923c423ec683fee9a0eb5fb2fe83989")
        assert cache["revision"] == revision and cache["parent"] == current["prior_revision"]
        assert cache["disposition"] == "exclude client timing from conclusions"
        assert len(cache["files"]) == 30
        assert {"query.py", "client.py", "_connected.py"} <= cache["files"].keys()
        for module in cache["files"].values():
            assert all(len(bytes.fromhex(module[key])) == 32
                       for key in ("source_sha256", "bytecode_sha256"))
        print("Client bytecode differed. Preserve clocks for audit only.")
    assert identity["prior_observations_sha256"] == baseline["observations_sha256"]
    assert identity["current_observations_sha256"] == current["observations_sha256"]
    assert (identity["prior_files"], identity["current_files"]) == (prior_files, current_files)
    assert identity["prior_digest"] != identity["current_digest"]
    assert len(set(identity["changed"])) == len(identity["changed"]) == changed
    if revision in FRESH_SETUP:
        assert identity["native_sha256"] == current["current"]["runtime_sha256"]
        for side, request, count in (("prior", baseline, prior_files), ("current", current, current_files)):
            preflight = identity[side + "_preflight"]
            seal = identity[side + "_seal"]
            encoded = (json.dumps(seal, indent=2, sort_keys=True) + "\n").encode()
            assert hashlib.sha256(encoded).hexdigest() == request["current"]["seal_sha256"]
            assert preflight["freeze"] == seal["freeze_sha256"]
            assert preflight["revision"] == request["current"]["revision"]
            assert preflight["verified_no_source_package_bytecode"] is True
            assert preflight["modules"] == count
        assert identity["prior_preflight"]["python"] == identity["current_preflight"]["python"]
        assert changes["dataframe"].count == 459
        assert changes["dataframe"].faster[0] == faster
        assert (changes["dataframe"].faster[5], changes["all"].faster[5]) == FRESH_SETUP[revision]
        if revision == FIRST_USE:
            assert faster == 459
            assert changes["all"].delta[5] < 0
            assert all(changes[role].delta[5] < 0 for role in ("matched", "prepared"))
        elif revision in SETUP_WINS:
            assert setup_improved(changes)
        medians = [median(Decimal(r["setup_s"]) for row, r in zip(rows, data, strict=True)
                          if row["role"] != "interface" and row["surface"] == "dataframe")
                   for data in (retained_records, records)]
        print("Fresh DataFrame setup", faster, "medians", *medians)
        return
    clocks = read(folder, "lifecycle.csv", identity["lifecycle_sha256"])
    samples = {"prior": [], "current": []}
    totals = Counter()
    for clock, previous, row in zip(clocks, old, rows, strict=True):
        assert clock["seq"] == previous["seq"] == row["seq"]
        assert clock["prior_packet_sha256"] == previous["current_packet_sha256"]
        for side in ("prior", "current", "polars"):
            fields = [clock[f"{side}_{k}_s"] for k in ("setup", "delivery", "workflow")]
            if side == "polars" and row["role"] != "matched":
                assert fields == ["", "", ""]
                continue
            setup, delivery, workflow = map(Decimal, fields)
            collect = Decimal(row[f"{side}_collect_s"])
            assert min(setup, delivery, workflow, collect) >= 0
            assert abs(workflow - setup - collect - delivery) < Decimal("1e-8")
            if row["role"] != "interface":
                totals[side, row["role"]] += workflow
                if row["surface"] == "dataframe" and side in samples:
                    samples[side].append(setup)
    before, after = samples.values()
    assert len(before) == len(after) == 459
    assert sum(a > b for a, b in zip(before, after, strict=True)) == faster
    print("Fresh DataFrame setup", len(before), "medians", median(before), median(after))
    for role in ("matched", "prepared"):
        print(role, "public workflow seconds", totals["prior", role], totals["current", role])


def check_audits(read, folder, snapshot, current, rows):
    """Cross-check the archived worker summaries against the ordered slot records."""
    receipt = read(folder, "receipt-audit.json", current["receipt_audit_sha256"])
    comparison = read(folder, "comparison.json", current["comparison_sha256"])
    surfaces = read(folder, "surface-audit.json", snapshot.surfaces)
    assert comparison["prior"] == current["prior_revision"]
    assert comparison["original"] == receipt["previous"]
    assert comparison["sha256"]["report/receipt-audit.json"] == surfaces["receipt_sha256"] == current["receipt_audit_sha256"]
    assert receipt["tree"] == snapshot.tree
    assert receipt["candidate"] == comparison["candidate"] == surfaces["candidate"] == snapshot.revision
    assert receipt["previous_failures"] == comparison["previous_failures"] == [789, 792]
    assert receipt["new_polars"] == comparison["new_polars"] == 0
    assert receipt["reused_polars"] == comparison["polars_reused"] == 318
    assert receipt["current_jobs"] == receipt["current_successes"] == receipt["present_native_no_fallback"] == len(rows)
    assert receipt["current_result_rows"] == sum(int(r["rows"]) for r in rows) == 10311
    assert not comparison["semantically_checked_output_differences"]
    assert comparison["observations"]["current"]["denied_reservations"] == 0
    assert comparison["observations"]["current"]["total_spill_bytes"] == 0
    for role in ("matched", "prepared", "interface"):
        group = [r for r in rows if r["role"] == role]
        totals = comparison["cohorts"][role]
        audit = receipt["cohorts"][role]
        assert audit["requests"] == totals["requests"] == len(group)
        assert audit["saved_polars_engine_seconds"] is None
        for clock in ("engine_s", "collect_s"):
            for side in ("prior_", "current_"):
                name = side + clock
                assert Decimal(totals[name]) == sum(Decimal(r[name]) for r in group)
        assert audit["current_native_nanos"] == Decimal(totals["current_engine_s"]) * 10**9
        assert Decimal(audit["current_public_seconds"]) == Decimal(totals["current_collect_s"])
        if role == "matched":
            saved = sum(Decimal(r["polars_collect_s"]) for r in group)
            assert Decimal(audit["saved_polars_public_seconds"]) == Decimal(totals["polars_collect_s"]) == saved
            wins = [int(r["seq"]) for r in group if Decimal(r["current_collect_s"]) < Decimal(r["polars_collect_s"])]
            assert wins == comparison["public_wins"] == receipt["public_wins"]
        else:
            assert audit["saved_polars_public_seconds"] is totals["polars_collect_s"] is None
    check_answers(surfaces, rows)


def check_answers(audit, rows):
    by_seq = {int(r["seq"]): r for r in rows}
    groups = audit["answer_groups"]
    assert audit["format_row_matches"] == audit["format_schema_matches"] == len(groups) == 159
    assert audit["unchanged_native_answers"] == 159 and not audit["multiple_answer_encodings"]
    assert sorted(i for g in groups for i in g["slots"]) == sorted(by_seq)
    for g in groups:
        cases = [by_seq[i] for i in g["slots"]]
        assert g["rows_match"] and g["schema_match"] and len(g["output_sha256"]) == 1
        base = [r["format"] for r in cases if r["role"] != "interface"]
        assert sorted(base) == ["arrow-ipc", "parquet", "vortex"]
        assert {(r["profile"], r["query"]) for r in cases} == {(g["profile"], g["query"])}
        assert len({r["rows"] for r in cases}) == 1
    # The independent reference allows the original floating-point tolerance.
    different = {(g["profile"], g["query"]) for g in groups if g["output_sha256"] != [g["expected_sha256"]]}
    assert different == {("million", "variance_reduction"), ("shuffled", "variance_reduction")}
    assert set(audit["surfaces"]) == {"join", "top_k", "window"}
    for query, proof in audit["surfaces"].items():
        expected = {r["surface"]: i for i, r in by_seq.items()
                    if r["query"] == query and r["profile"] == "small" and r["format"] == "parquet"}
        assert len(expected) == 5 and proof["slots"] == expected
        assert proof["identical_answers"] and not proof["differences"]
        assert proof["shared"] == proof["identical"] == len(set(proof["shared_field_names"])) == 121
        digests = proof["shared_field_sha256"]
        assert digests.keys() == expected.keys() and len(set(digests.values())) == 1


def check_work(prior, rows, before, work):
    assert [(w["side"], w["seq"]) for w in work] == [
        (side, row["seq"]) for side in ("prior", "current") for row in rows
    ]
    # Unobserved measures can be absent in one pair of builds. A published
    # zero is an observation and must match exactly.
    for prev, old in zip(before, work[:len(rows)], strict=True):
        fields = (prev.keys() | old.keys()) - {"side"}
        assert all(prev.get(k, "") == old.get(k, "") for k in fields), old["seq"]
    prior["check_work"](rows, work[len(rows):])
    cases = {r["seq"]: r for r in rows}
    for w in work:
        row = cases[w["seq"]]
        if w["side"] == "current" and row["fact_projected_field_count"]:
            assert 0 < int(row["fact_projected_field_count"]) <= 38
            assert w["runtime_filter_admitted"] == row["filters_admitted"]
            assert w["runtime_filter_rejected_rows"] == row["filter_rows_rejected"]
        if w["native_input_columnar_buffer_bytes_transferred"]:
            transferred = int(w["native_input_columnar_buffer_bytes_transferred"])
            assert 0 <= transferred <= int(w["native_input_columnar_allocation_bytes_transferred"])
        if w["native_source_ranked_sources"] and int(w["native_source_ranked_sources"]):
            assert int(w["native_source_ranked_sources"]) == int(w["input_sources"]) == 1
            assert int(w["native_source_ranked_selected_rows"]) <= int(w["native_source_ranked_rank_rows"])
            assert int(w["input_data_read_bytes"]) == (
                int(w["native_source_ranked_rank_read_bytes"]) + int(w["native_source_ranked_payload_read_bytes"])
            )
        assert not w["parquet_unaccounted_data_bytes"] or int(w["parquet_unaccounted_data_bytes"]) == 0
        if w["segment_lookups"]:
            assert int(w["segment_cross_call_hits"]) <= int(w["segment_hits"]) <= int(w["segment_lookups"])
        for key in (k for k in w if k.endswith("_considered")):
            name = key.removesuffix("_considered")
            if name + "_executed" not in w:
                continue
            values = [w[name + "_" + suffix] for suffix in ("considered", "admitted", "declined", "executed")]
            if any(values):
                considered, admitted, declined, executed = map(int, values)
                assert considered == admitted + declined and 0 <= executed <= admitted, (w["seq"], key)
                assert considered > 0 and declined >= 0
                assert bool(admitted) == bool(w[name + "_admission_reasons"])
                assert bool(declined) == bool(w[name + "_decline_reasons"])


def check_ranked_formats(rows, work, formats):
    """Match winner selection and whole-group accounting across the declared ranked inputs."""
    by_seq = {row["seq"]: row for row in rows}
    prior = {w["seq"]: w for w in work if w["side"] == "prior"}
    current = {w["seq"]: w for w in work if w["side"] == "current"}
    ranked = {
        seq for seq, w in current.items() if int(w["native_source_ranked_sources"] or 0)
    }
    expected = {
        seq for seq, r in by_seq.items() if r["role"] == "matched" and r["query"] == "top_k"
        and r["profile"] in ("million", "scale") and r["format"] in formats
    }
    assert ranked == expected and len(ranked) == 2 * len(formats)
    for profile, size in (("million", 1_000_000), ("scale", 5_000_000)):
        decisions = {}
        for seq in sorted(ranked, key=int):
            row = by_seq[seq]
            if row["profile"] != profile:
                continue
            previous, now = prior[seq], current[seq]
            groups = int(now["native_source_ranked_rank_group_visits"])
            visits = int(now["native_source_ranked_payload_group_visits"])
            winners = int(now["native_source_ranked_selected_rows"])
            payload = int(now["native_source_ranked_payload_rows"])
            assert int(now["native_source_ranked_sources"]) == 1
            rank_bytes = int(now["native_source_ranked_rank_read_bytes"])
            payload_bytes = int(now["native_source_ranked_payload_read_bytes"])
            assert rank_bytes > 0 and payload_bytes > 0
            assert rank_bytes + payload_bytes == int(now["input_data_read_bytes"])
            assert size == int(now["native_source_ranked_rank_rows"])
            assert winners == int(row["rows"]) == 31
            assert 0 < visits <= winners < groups and winners <= payload <= size
            assert int(now["region_exclusion_considered"]) == groups
            assert int(now["region_exclusion_admitted"]) == groups - visits
            assert int(now["region_exclusion_declined"]) == visits
            assert int(now["region_exclusion_executed"]) == groups - visits
            assert int(now["region_exclusion_observed_regions"]) == groups
            assert int(now["region_exclusion_observed_excluded_regions"]) == groups - visits
            fmt = row["format"]
            decisions[fmt] = (groups, visits, winners, payload)
            print("ranked", seq, fmt, profile, "groups, payload groups, winners, payload rows", decisions[fmt])
            for key in ("input_data_read_bytes", "input_metadata_read_bytes", "input_data_read_requests"):
                print(" ", key, int(previous[key]), int(now[key]))
        assert set(decisions) == set(formats) and len(set(decisions.values())) == 1


def check_operator_work(rows, previous, work, operators):
    """Reconcile source certificate counters with the subset also reported by the join planner."""
    prefix = ("ordering_prefix_batches", "ordering_prefix_rows_validated",
              "ordering_prefix_peak_retained_buffer_bytes")
    direct = ("chains_declined_duplicates", "chains_declined_representation",
              "source_batches_declined", "validated_cells")
    fields = ["seq"] + [side + "_" + key for side in ("prior", "current") for key in prefix + direct]
    assert list(operators[0]) == fields
    assert [op["seq"] for op in operators] == [row["seq"] for row in rows]
    assert len({r["seq"] for r in rows}) == len(rows)
    for side, source in (("prior", previous), ("current", rows)):
        counts = Counter()
        groups = Counter()
        for op, row, w in zip(operators, source, (w for w in work if w["side"] == side), strict=True):
            assert op["seq"] == row["seq"] == w["seq"] and list(op) == fields
            values = {key: op[side + "_" + key] for key in prefix + direct}
            for v in values.values():
                assert v is not None and (not v or str(int(v)) == v and int(v) >= 0)
            seen = [bool(values[k]) for k in prefix]
            assert all(seen) or not any(seen)
            if any(seen):
                batches, validated, peak = (int(values[k]) for k in prefix)
                assert batches <= validated
                if not batches:
                    assert validated == peak == 0
                counts["prefix_observed"] += 1
                counts["prefix_active"] += bool(batches)
            else:
                assert row["format"] == "vortex"
                counts["prefix_absent"] += 1
            # A missing projected-field section is not evidence that the join did no work.
            for key in direct + ("chains_considered", "source_batches_direct"):
                actual = values[key] if key in direct else w["direct_aggregate_" + key]
                assert str(int(actual)) == actual and int(actual) >= 0
                assert row[key] == (actual if row["fact_projected_field_count"] else "")
            considered = int(w["direct_aggregate_chains_considered"])
            declined = int(values["source_batches_declined"])
            consumed = int(w["direct_aggregate_source_batches_direct"])
            assert int(values["chains_declined_duplicates"]) + int(values["chains_declined_representation"]) <= considered
            if not considered:
                assert not (declined or consumed or int(values["validated_cells"]))
            if not consumed:
                assert int(w["direct_aggregate_aggregate_rows"]) == int(values["validated_cells"]) == 0
            if consumed:
                groups[row["query"]] += 1
            counts["direct_requests"] += bool(consumed)
            counts["declined_requests"] += bool(declined)
            counts["validated_cells"] += int(values["validated_cells"])
            if row["profile"] == "scale" and row["query"] in ("high_cardinality_group", "window", "join"):
                print(side, row["format"], row["query"], "prefix rows, logical join cells",
                      values["ordering_prefix_rows_validated"] or None, values["validated_cells"])
        print(side, "operator observations", sorted(counts.items()))
        print(side, "requests with direct batches", sorted(groups.items()))


def check_join_and_order_changes(rows, work, operators):
    """Verify where work changed independently of clocks or strategy labels."""
    before, after = ({w["seq"]: w for w in work if w["side"] == side} for side in ("prior", "current"))
    names = {"semi_join_group", "anti_join_group", "product_left_group", "entity_left_group",
             "right_outer_group", "full_outer_group"}
    sources = {"arrow-ipc", "parquet", "vortex"}
    profiles = {"small", "shuffled", "million"}
    cells = {(profile, fmt) for fmt in sources for profile in profiles}
    observed, declined, prefix = set(), set(), set()
    changed = []
    left = []
    for r, op in zip(rows, operators, strict=True):
        seq, profile, fmt, query = (r[k] for k in ("seq", "profile", "format", "query"))
        prev, now = before[seq], after[seq]
        direct = "direct_aggregate_source_batches_direct"
        prior_batches, batches = int(prev[direct]), int(now[direct])
        if prior_batches:
            assert batches
        if batches and not prior_batches:
            observed.add((profile, fmt, query))
            changed.append(r)
            assert int(now["direct_aggregate_aggregate_rows"]) == int(now["direct_aggregate_match_rows"]) > 0
            assert int(op["current_source_batches_declined"]) == 0
            if profile == "million":
                width = "native_relational_operator_workers"
                assert (prev[width], now[width]) == ("1" if fmt == "arrow-ipc" else "2", "1")
                if query in ("product_left_group", "entity_left_group"):
                    left.append(r)
        if int(op["current_chains_declined_duplicates"]):
            assert query == "fanout_group" and int(op["current_source_batches_declined"]) > 0
            assert not (batches or prior_batches)
            declined.add((profile, fmt))
        if profile == "scale" and query in ("high_cardinality_group", "window"):
            field = "_ordering_prefix_rows_validated"
            assert op["prior" + field] == ("5000000" if query == "window" else "3161324")
            assert op["current" + field] == r["rows"] == "31"
            prefix.add((fmt, query))
    assert observed == {(p, f, q) for p, f in cells for q in names} and len(changed) == 54
    assert declined == cells
    assert prefix == {(fmt, q) for fmt in sources for q in ("window", "high_cardinality_group")}
    assert len(left) == 6
    for title, selected in (("new direct joins", changed), ("million-row left joins", left)):
        for role in ("matched", "prepared"):
            cases = [r for r in selected if r["role"] == role]
            timings = [sum(Decimal(r[side + "_engine_s"]) for r in cases) for side in ("prior", "current")]
            totals = [sum(int(after[r["seq"]]["direct_aggregate_" + field]) for r in cases)
                      for field in ("source_batches_direct", "aggregate_rows")]
            print(title, role, len(cases), "engine seconds", *timings, "batches, positions", *totals)


def check_range_changes(rows, work, previous, operators):
    """Reconcile grants, join positions and actual scan work across the range change."""
    def excluded(w):
        return int(w["parquet_key_rows_excluded"] or 0)

    joined = set()
    widths = Counter()
    extra = {}
    positions = Counter()
    before, after = (work[:len(rows)], work[len(rows):])
    for row, old, new, earlier, op in zip(rows, before, after, previous, operators, strict=True):
        seq, fmt = row["seq"], row["format"]
        assert seq == old["seq"] == new["seq"] == earlier["seq"] == op["seq"]
        # The same position obligations survived the worker change. The
        # ordering receipts do not describe the window's working buffer.
        for key in op:
            if key.startswith("prior_"):
                now = "current_" + key.removeprefix("prior_")
                assert earlier[now] == op[key] == op[now]
        for key in ("input_data_read_bytes", "direct_aggregate_aggregate_rows", "direct_aggregate_match_rows"):
            assert old[key] == new[key]
        direct = "direct_aggregate_source_batches_direct"
        assert bool(int(new[direct])) == bool(int(old[direct]))
        for owner in ("source", "operator"):
            key = "native_relational_" + owner + "_workers"
            assert old[key] in {"0", "1", "2"}
            if old[key] == new[key]:
                continue
            assert (old[key], new[key]) == ("1", "2")
            widths[owner, fmt] += 1
            if owner == "operator" and int(new[direct]):
                joined.add((row["profile"], row["query"], fmt))
                positions[fmt] += int(new["direct_aggregate_aggregate_rows"])
                assert new["native_relational_source_workers"] == "2"
        additional = excluded(old) - excluded(new)
        for key in ("relational_scan_rows_delivered", "input_rows_decoded"):
            assert int(new[key] or 0) - int(old[key] or 0) == additional
        if additional:
            assert fmt == "parquet" and int(new[direct]) > 0
            for side, decoded in ((old, 131072), (new, 65536)):
                assert int(side["native_input_parquet_key_filter_rows_decoded"]) == decoded
                assert int(side["native_input_parquet_key_filter_rows_selected"]) == decoded - excluded(side)
            extra[seq] = additional
    assert widths == {("source", "arrow-ipc"): 95, ("source", "vortex"): 17,
                      ("operator", "arrow-ipc"): 47, ("operator", "parquet"): 17, ("operator", "vortex"): 17}
    formats = {"parquet", "arrow-ipc", "vortex"}
    names = {"join", "entity_left_group", "product_inner_group", "product_left_group",
             "right_outer_group", "full_outer_group", "semi_join_group", "anti_join_group"}
    pairs = {(p, q) for p in ("shuffled", "million") for q in names} | {("scale", "join")}
    assert joined == {(p, q, fmt) for p, q in pairs for fmt in formats}
    assert positions == {fmt: 13_490_512 for fmt in formats}
    assert extra == {"521": 1240, "541": 1318, "602": 1240, "614": 1240, "759": 1316}
    print("Worker grants increased", sorted(widths.items()), "grouped joins", len(joined))
    print("Additional rows delivered with identical data bytes", sum(extra.values()))


def check_matched_join_demands(rows, work, operators):
    """Compare logical checks only for equal positive direct match counts."""
    groups = {}
    current = (w for w in work if w["side"] == "current")
    for row, w, op in zip(rows, current, operators, strict=True):
        if row["role"] == "interface" or row["family"] not in {"joins", "multiway_joins"}:
            continue
        group = groups.setdefault((row["profile"], row["query"]), {})
        assert row["format"] not in group
        group[row["format"]] = (
            int(w["direct_aggregate_match_rows"]), int(op["current_validated_cells"]),
            int(op["current_chains_declined_duplicates"]), int(row["rows"]),
        )
        if row["query"] == "join" and row["profile"] == "scale":
            if row["format"] == "vortex":
                assert row["fact_projected_field_count"] == "12"
            else:
                assert (w["input_projected_columns"], w["input_available_columns"]) == ("5", "43")

    formats = ("parquet", "arrow-ipc", "vortex")
    exclusions = Counter()
    matched = []
    for (profile, query), group in groups.items():
        assert set(group) == set(formats)
        matches, cells, duplicates, outputs = zip(*(group[f] for f in formats), strict=True)
        if matches == (0, 0, 0):
            assert query == "fanout_group" and duplicates == (1, 1, 1)
            exclusions[query] += 1
            continue
        assert min(matches) > 0
        if len(set(matches)) != 1:
            assert query in {"star_entities_first", "star_products_first"}
            exclusions[query] += 1
            continue
        assert len(set(outputs)) == 1 and cells[0] == cells[1] < cells[2]
        if (profile, query) == ("scale", "join"):
            assert outputs[0] == 31 and matches[0] == 4_901_137
            assert cells == (14_703_411, 14_703_411, 63_714_781)
        matched.append((matches[0], *cells))

    assert exclusions == {"fanout_group": 3, "star_entities_first": 3, "star_products_first": 3}
    assert len(matched) == 25
    totals = tuple(map(sum, zip(*matched, strict=True)))
    assert totals == (13_518_973, 38_411_513, 38_411_513, 168_194_299)
    return totals


def check_local_read_gaps(folder, rows, work):
    """Distinguish Vortex segment demand from completed local I/O."""
    if folder.name != "local-file-read-gaps":
        return
    columns = ("vortex_segment_requests", "vortex_completed_read_requests", "vortex_completed_read_bytes")
    by_key = {
        (x["seq"], x["side"]): tuple(int(x[k] or 0) for k in columns)
        for x in work
    }
    assert len(by_key) == len(work) == 978
    changes = []
    samples = {r["seq"] for r in rows if r["role"] == "prepared"}
    assert len(samples) == 159
    for r in rows:
        seq = r["seq"]
        before, after = (by_key[seq, s] for s in ("prior", "current"))
        if seq not in samples:
            assert before == after == (0, 0, 0)
            continue
        for segments, requests, size in (before, after):
            assert segments >= requests >= 0
            assert size >= 0 and bool(segments) == bool(requests) == bool(size)
        assert before[0] == after[0]
        if before != after:
            changes.append((before, after))
    for side, expected in (("prior", (80334, 30126, 2661848568)), ("current", (80334, 36816, 1768177144))):
        actual = [by_key[seq, side] for seq in samples]
        assert sum(bool(s) for s, _, _ in actual) == 142
        assert tuple(map(sum, zip(*actual, strict=True))) == expected
    assert len(changes) == 52
    assert sum(b[1] > a[1] for a, b in changes) == 50
    assert sum(b[2] < a[2] for a, b in changes) == 49
    assert sum(b[2] == a[2] for a, b in changes) == 1
    assert by_key["791", "prior"] == (11245, 622, 577943792)
    assert by_key["791", "current"] == (11245, 3086, 334653840)
    assert by_key["792", "prior"] == (4888, 2444, 235677492)
    assert by_key["792", "current"] == (4888, 3054, 144821780)


def check_dictionary_masks(read, folder, previous, rows, work):
    """Reconcile complete text evaluations, including projection and non-dictionary controls."""
    if folder.name != "length-filter-masks":
        return
    details = read(folder.parent, "dictionary-masks.csv",
                   "c6972b24e22842ca4a69580bcaffa4247a1698bf54ecf8eb039b0256b35ce8bf")
    observations = {
        (r["seq"], side): r
        for side, group in (("prior", previous), ("current", rows)) for r in group
        if r["query"] in {"string_filter", "text_expression_order"}
    }
    scans = {(r["seq"], r["side"]): int(r["relational_scan_rows_delivered"] or 0) for r in work}
    by_key = {(r["seq"], r["side"]): r for r in details}
    assert len(details) == len(by_key) == 42 and by_key.keys() == observations.keys()
    totals = {"prior": 0, "current": 0}
    masks = dictionary_masks = mask_rows = packed = 0
    for key, row in by_key.items():
        seq, side = key
        request = observations[key]
        assert row["packet_sha256"] == request["current_packet_sha256"]
        population = scans[key]
        assert int(row["logical_rows"]) == population > 0
        batches = (population + 2047) // 2048
        assert int(row["batches"]) == batches
        native = request["format"] == "vortex"
        # Only the single-row tail of the small Vortex file lacks domain reduction.
        tail = int(native and population == 4097)
        dictionaries = batches - tail if native else 0
        encoded = population - tail if native else 0
        assert int(row["dictionary_batches"]) == dictionaries
        assert int(row["no_dictionary_batches"]) == (0 if native else batches)
        assert int(row["no_reduction_batches"]) == tail
        assert int(row["capacity_declines"]) == 0
        assert int(row["domain_slots"]) == int(row["referenced_values"]) == 6 * dictionaries
        assert int(row["dictionary_kernel_calls"]) == 6 * dictionaries
        assert int(row["code_rows_inspected"]) == encoded
        assert int(row["row_kernel_calls"]) == population - encoded
        mask_fields = ("mask_output_rows", "mask_dictionary_rows", "mask_packed_bytes")
        if side == "prior":
            assert all(row[field] == "" for field in mask_fields)
            selected, borrowed, size = 0, 0, 0
        else:
            selected, borrowed, size = (int(row[field]) for field in mask_fields)
        active = side == "current" and request["query"] == "string_filter"
        assert selected == (population if active else 0)
        assert borrowed == (encoded if active else 0)
        # Every non-final 2,048-row batch ends on an exact byte boundary.
        assert size == (selected + 7) // 8
        copied = int(row["code_rows_copied"])
        assert copied == int(row["retained_dictionary_rows"]) == encoded - borrowed
        assert int(row["row_output_rows"]) == population - selected - copied
        masks += selected > 0
        dictionary_masks += borrowed > 0
        mask_rows += selected
        packed += size
        totals[side] += copied
    assert (masks, dictionary_masks, mask_rows, packed) == (12, 4, 18_312_300, 2_289_042)
    assert totals == {"prior": 7_208_198, "current": 1_104_099}
    # Matching work counters do not identify the cause of a timing difference.
    counters = {(item["seq"], item["side"]): item for item in work}
    controls = {}
    for role in ("matched", "prepared", "interface"):
        paired = [
            item for item in rows if item["role"] == role and item["query"] != "string_filter"
            and all(counters[item["seq"], "current"][key] == counters[item["seq"], "prior"][key]
                    for key in work[0] if key != "side")
        ]
        slower = sum(Decimal(item["current_engine_s"]) > Decimal(item["prior_engine_s"])
                     for item in paired)
        controls[role] = (len(paired), slower)
    assert controls == {"matched": (308, 280), "prepared": (132, 128), "interface": (12, 12)}
    print("Other requests with unchanged recorded work and slower execution", controls)
    print("Length masks", masks, "dictionary masks", dictionary_masks, "packed bytes", packed,
          "codes copied on all text requests", totals["prior"], totals["current"])


def check_source_reuse(read, folder, previous, rows, work):
    """Bind compact packet extracts to both observed revisions and recompute the affected work."""
    if folder.name not in {"projected-replay", "held-membership-demand"}:
        return
    observations = {
        (r["seq"], side): r
        for side, group in (("prior", previous), ("current", rows)) for r in group
    }
    by_key = {(w["seq"], w["side"]): w for w in work}
    if folder.name == "projected-replay":
        details = read(folder.parent, "replay-work.csv",
                       "8a949f478edcd9792e85cdbb5d969f19d948a50c02d81868cb183f72e1721b58")
        eligible = {key for key, w in by_key.items() if w["native_replay_executed"] not in ("", "0")}
        replay = {(r["seq"], r["side"]): r for r in details}
        assert len(details) == len(replay) == 84 and eligible == replay.keys()
        for key, row in replay.items():
            assert observations[key]["current_packet_sha256"] == row["packet_sha256"]
        totals = [0, 0]
        missing = changed = 0
        same = ("rows_detached", "batches_detached", "spilled_sources", "prefilled_sources")
        for seq, side in sorted(replay):
            if side != "current":
                continue
            old, new = replay[seq, "prior"], replay[seq, side]
            request = observations[seq, side]
            if request["role"] == "prepared" and request["family"] == "cte_composition":
                assert all(r[k] == "" for r in (old, new) for k in (*same, "buffer_bytes_copied"))
                missing += 1
                continue
            assert all(old[k] == new[k] and int(old[k]) >= 0 for k in same)
            a, b = (int(r["buffer_bytes_copied"]) for r in (old, new))
            totals[0] += a
            totals[1] += b
            assert 0 <= b <= a
            assert (b < a) == (request["query"] in {"set_except_reduction", "set_intersect_reduction"})
            changed += b < a
        assert (totals, missing, changed) == ([292_345_044, 257_013_844], 6, 12)
        print("Replay requests with copy counts", 42 - missing, "lower", changed, "bytes", *totals)
        return

    details = read(folder.parent, "membership-fields.csv",
                   "0e13f3cccc213942cdcce12f72789a45f074ebc448a8e0fbc9c47dd6fecd19f8")
    eligible = {key for key, r in observations.items()
                if r["role"] == "prepared" and r["query"] in {"subquery_null_aware_anti", "subquery_membership"}}
    scans = {}
    for row in details:
        key = row["seq"], row["side"]
        assert row["packet_sha256"] == observations[key]["current_packet_sha256"]
        projected = row["projected_columns"].split()
        assert projected and len(set(projected)) == len(projected)
        group = scans.setdefault(key, [])
        assert len(group) + 1 == int(row["scan"])
        group.append(projected)
    assert len(scans) == 12 and scans.keys() == eligible and all(len(g) == 2 for g in scans.values())
    narrower = []
    for seq, side in sorted(scans):
        if side != "current":
            continue
        old, new = scans[seq, "prior"], scans[seq, side]
        if observations[seq, side]["query"] == "subquery_membership":
            assert old == new
            continue
        assert old[0] == new[0] == ["entity_id"]
        assert (len(old[1]), len(new[1])) == (38, 12)
        assert new[1] == [name for name in old[1] if name in new[1]]
        narrower.append(seq)
    assert set(narrower) == {"239", "484", "729"}
    reads = [sum(int(by_key[seq, side]["vortex_completed_read_bytes"]) for seq in narrower)
             for side in ("prior", "current")]
    assert reads == [128_325_440, 104_670_148]
    print("Narrower membership scans", len(narrower), "completed Vortex read bytes", *reads)


def source_work(rows, work):
    for fmt in ("arrow-ipc", "parquet", "vortex"):
        ids = {r["seq"] for r in rows if r["format"] == fmt and r["role"] != "interface"}
        assert len(ids) == 159
        fields = [
            "metadata_count_executed", "runtime_filter_admitted", "runtime_filter_rejected_rows",
            "input_projected_columns", "input_data_read_bytes", "input_metadata_read_bytes",
            "native_input_parquet_key_filter_rows_decoded", "native_input_parquet_payload_rows_decoded",
            "vortex_completed_read_requests", "vortex_completed_read_bytes", "segment_hits",
            "relational_ordered_window_stages", "direct_aggregate_source_batches_direct",
            "direct_aggregate_probe_filters_pushed", "direct_aggregate_match_rows",
            "direct_aggregate_aggregate_rows",
        ]
        print(fmt, "work per field as (observed requests, positive requests, sum)")
        for key in fields:
            changes = []
            for side in ("prior", "current"):
                values = [int(w[key]) for w in work if w["side"] == side and w["seq"] in ids and w.get(key)]
                changes.append((len(values), sum(v > 0 for v in values), sum(values)) if values else None)
            if any(changes):
                print(" ", key, changes[0], changes[1])


def engine_decisions(history, workflow_trials):
    """Use accepted timings, keeping the two complete populations independent."""
    assert len({s.revision for s in SERIES}) == len(SERIES)
    assert len({revision for revision, _ in history}) == len(history)
    trials = {s.revision: s.disposition for s in SERIES if s.disposition is not None}
    gains = Counter()
    for role, size in (("matched", 318), ("prepared", 159)):
        reference = None
        for revision, rows in history:
            group = [r for r in rows if r["role"] == role]
            assert len(group) == size
            times = [Decimal(r["current_engine_s"]) for r in group]
            assert all(t.is_finite() and t > 0 for t in times)
            total = sum(times)
            disposition = trials.get(revision)
            if reference is not None:
                prior, before = reference
                gains[revision] += total < before
                action = "advance" if total < before else "retain"
                if disposition == "drop":
                    action = "discard candidate"
                elif disposition == "workflow":
                    action = "retain for complete workflow, keep prior engine reference"
                elif disposition == "first-use":
                    action = "retain for setup, keep prior engine reference"
                print(role, revision[:9], "engine seconds", total, "reference", prior[:9], before, action)
            if disposition not in ("drop", "first-use", "workflow") and (reference is None or total < reference[1]):
                reference = revision, total
    for revision, _ in history:
        disposition = trials.get(revision)
        if disposition is None:
            continue
        assert (disposition == "repair") == (revision in {
            "c0d71325d6e45b41337b8938f69291314af95e56",
            "56e787d8effbae15b5162fa30bdfc2208b9c0e3f",
        })
        if disposition == "first-use":
            assert revision in FRESH_SETUP
            if revision == FIRST_USE:
                # The original one-time exception lost both native comparisons.
                assert gains[revision] == 0
            else:
                assert revision in SETUP_WINS
        elif disposition != "repair" and revision not in workflow_trials:
            assert (disposition == "ship") == (gains[revision] == 2), revision
        print(revision[:9], disposition, "lower complete totals", gains[revision])


def work_breakdown(prior, rows, work):
    """Separate input scale from format and distinguish missing work from a zero."""
    before = {w["seq"]: w for w in work if w["side"] == "prior"}
    after = {w["seq"]: w for w in work if w["side"] == "current"}
    matched = [r for r in rows if r["role"] == "matched"]
    for large in (True, False):
        group = [r for r in matched if (r["profile"] == "scale") == large]
        assert len(group) == (24 if large else 294)
        same = sum(
            all(before[r["seq"]][k] == after[r["seq"]][k] for k in before[r["seq"]] if k != "side")
            for r in group
        )
        prior["report"]("scale" if large else "other sizes", group)
        print("  identical observed work", same, "of", len(group))

    def gap(group):
        return prior["total"](group, "current_collect_s") - prior["total"](group, "polars_collect_s")

    families = {"joins", "grouped_aggregation", "windows"}
    core = [r for r in matched if r["family"] in families]
    print("public gap for", sorted(families), gap(core), "of", gap(matched))
    stars = [r for r in matched if r["family"] == "multiway_joins"]
    prior["report"]("two dimensions", stars)
    for key in ("probe_filters_pushed", "match_rows", "aggregate_rows"):
        field = "direct_aggregate_" + key
        print(" ", key, *(sum(int(side[r["seq"]][field]) for r in stars) for side in (before, after)))


def report_collection(rows, role):
    """Separate the remainder of the same public call from engine execution."""
    for profile in ("all", "small"):
        group = [r for r in rows if profile == "all" or r["profile"] == profile]
        if profile == "small":
            assert len(group) == {"matched": 98, "prepared": 49}[role]
        outer = [Decimal(r["current_collect_s"]) for r in group]
        inner = [Decimal(r["current_engine_s"]) for r in group]
        deltas = [a - b for a, b in zip(outer, inner, strict=True)]
        assert all(t.is_finite() and t >= 0 for t in deltas)
        print(
            role, profile, len(group), "public call seconds", sum(outer),
            "engine seconds", sum(inner), "remaining seconds", sum(deltas),
            "median remaining milliseconds", median(deltas) * 1000,
        )


def check_window_trials(folder, rows):
    """Recompute the targeted observations separately from both ship decisions."""
    if folder.name == "reverse-partition-scatter":
        queries = {"window_lag", "window_lead"}
        expected = (
            ("matched", 12, 10, "0.921907001", "0.827168292"),
            ("prepared", 6, 6, "0.397938875", "0.343760540"),
        )
    elif folder.name == "moving-window-edges":
        queries = {"window"}
        expected = (
            ("matched", 8, 0, "1.723863043", "1.781179583"),
            ("prepared", 4, 0, "0.832183708", "0.859637957"),
        )
    else:
        return
    for role, size, faster, before, after in expected:
        calls = [r for r in rows if r["role"] == role and r["query"] in queries]
        assert len(calls) == len({r["seq"] for r in calls}) == size
        assert {r["query"] for r in calls} == queries
        assert all(r["family"] == "windows" for r in calls)
        old = [Decimal(r["prior_engine_s"]) for r in calls]
        new = [Decimal(r["current_engine_s"]) for r in calls]
        assert (sum(old), sum(new)) == (Decimal(before), Decimal(after))
        assert sum(a < b for a, b in zip(new, old, strict=True)) == faster
        if folder.name == "moving-window-edges":
            assert all(a > b for a, b in zip(new, old, strict=True))
        print(folder.name, role, "engine seconds", before, after, faster, "of", size, "faster")


def common_slowdowns(history):
    """Count recurring increases without adjusting any observed duration."""
    def check(names, base, excluded, counts, label):
        siblings = {s.revision for s in SERIES if Path(s.directory).name in names}
        assert len(siblings) == len(names)
        if not siblings.issubset(dict(history)):
            return
        parent, = [rev for rev, _ in history if rev.startswith(base)]
        original = {r["seq"]: r["current_engine_s"] for r in dict(history)[parent]}
        for role, expected, shared in counts:
            slow = []
            for revision, rows in history:
                if revision in siblings:
                    assert all(r["prior_engine_s"] == original[r["seq"]] for r in rows)
                    rest = [r for r in rows if r["role"] == role and r["query"] not in excluded]
                    assert len(rest) == expected
                    slow.append({r["seq"] for r in rest
                                 if Decimal(r["current_engine_s"]) > Decimal(r["prior_engine_s"])})
            assert len(set.intersection(*slow)) == shared
            print(role, shared, "of", expected, label)

    check({"decimal-coefficient-binding", "integer-rank-frequencies", "bounded-window-ranges"},
          "1fb9cf5e0", {"top_k", "median_reduction", "window"},
          (("matched", 296, 229), ("prepared", 148, 118)), "slower in all three trials")
    check({"held-membership-demand", "signed-membership-directory"},
          "b19a0d5f1", {"subquery_null_aware_anti", "subquery_membership"},
          (("matched", 306, 255), ("prepared", 153, 128)), "slower in both membership trials")


def report_operator_gaps(rows):
    """Use the six disjoint families from the operator experiments on the retained build."""
    groups = {
        "joins": 56,
        "windows": 26,
        "grouped_aggregation": 60,
        "sets": 24,
        "strings": 14,
        "other": 138,
    }
    parts = {name: [] for name in groups}
    matched = [r for r in rows if r["role"] == "matched"]
    assert len(matched) == len({r["polars_saved_seq"] for r in matched}) == 318
    for row in matched:
        name = row["family"]
        parts[name if name in groups else "other"].append(row)
    assert {name: len(part) for name, part in parts.items()} == groups

    def totals(calls):
        engine = sum(Decimal(r["current_engine_s"]) for r in calls)
        public = sum(Decimal(r["current_collect_s"]) for r in calls)
        saved = sum(Decimal(r["polars_collect_s"]) for r in calls)
        wins = sum(Decimal(r["current_collect_s"]) < Decimal(r["polars_collect_s"]) for r in calls)
        return engine, public, saved, public - saved, wins

    complete = totals(matched)
    by_family = {name: totals(part) for name, part in parts.items()}
    assert tuple(map(sum, zip(*by_family.values(), strict=True))) == complete
    print("Retained operator comparison, seconds on 318 matched public requests")
    for family, (engine, public, saved, gap, wins) in [*by_family.items(), ("all", complete)]:
        share = 100 * gap / complete[3] if complete[3] else None
        print(
            family, "engine", engine, "public", public, "Polars public", saved,
            "gap", gap, "gap percent", share, "faster calls", wins,
        )


def retained_breakdown(history):
    """Reproduce the cumulative comparison even when the last candidate lost."""
    trials = {s.revision: s.disposition for s in SERIES if s.disposition}
    start = next(i for i, (rev, _) in enumerate(history) if rev in trials)
    assert start and trials[history[start][0]] == "repair"
    previous, before = history[start - 1]
    revision, rows = next(pair for pair in reversed(history) if trials.get(pair[0]) != "drop")
    families = {
        "joins": ("joins", "multiway_joins"),
        "windows": ("windows",),
        "grouped": ("grouped_aggregation",),
        "sets": ("sets", "distinct"),
        "strings": ("strings",),
        "ordering": ("ordering",),
        "subqueries": ("subqueries",),
    }
    labels = {item: name for name, items in families.items() for item in items}
    assert len(labels) == sum(map(len, families.values()))
    print("Cumulative comparison", previous[:9], "to retained", revision[:9])
    report_operator_gaps(rows)
    for role, size in (("matched", 318), ("prepared", 159)):
        controls = {r["seq"]: r for r in before if r["role"] == role}
        current = [r for r in rows if r["role"] == role]
        assert len(controls) == len(current) == size
        assert controls.keys() == {r["seq"] for r in current}
        changes = {
            r["seq"]: Decimal(r["current_engine_s"])
            - Decimal(controls[r["seq"]]["current_engine_s"])
            for r in current
        }
        peak = max(changes, key=changes.get)
        print(
            role,
            "cumulative counts",
            sum(delta < 0 for delta in changes.values()), "faster",
            sum(delta == 0 for delta in changes.values()), "equal",
            sum(delta > 0 for delta in changes.values()), "slower",
            "largest delta", peak, changes[peak],
        )
        report_collection(current, role)
        for name in (*families, "other"):
            group = [r for r in current if labels.get(r["family"], "other") == name]
            reference = [controls[r["seq"]] for r in group]
            assert all(a["family"] == b["family"] for a, b in zip(reference, group, strict=True))
            first = sum(Decimal(r["current_engine_s"]) for r in reference)
            total = sum(Decimal(r["current_engine_s"]) for r in group)
            print(role, name, len(group), "engine seconds before", first, "retained", total)
            if role == "matched":
                difference = sum(
                    Decimal(r["current_collect_s"]) - Decimal(r["polars_collect_s"])
                    for r in group
                )
                print(name, "public seconds minus saved Polars", difference)


def verify(directory):
    if not __debug__ or len(sys.argv) != 1:
        raise SystemExit("Run with assertions enabled and no arguments")
    prior, old, before = previous()
    digest = prior["MANIFEST"]
    baseline = prior["read"](PRIOR, "requests.json", digest)
    history = [(baseline["current"]["revision"], old)]
    previous_operators = None
    clocks = runpy.run_path(str(ROOT / "native_request_clocks.py"))
    saved = None
    retained = None
    retained_records = None
    workflow_trials = set()
    for snapshot in SERIES:
        if snapshot.revision == WORKFLOW_START or workflow_trials:
            workflow_trials.add(snapshot.revision)
            assert snapshot.public_clocks and snapshot.disposition in {"workflow", "drop"}
        else:
            assert snapshot.disposition != "workflow"
        records = changes = None
        current, rows, work = observations(prior["read"], snapshot, baseline, digest, old)
        if snapshot.public_clocks:
            if saved is None:
                saved = prior["read"](clocks["SAVED"], "lifecycle.csv", clocks["POLARS_LIFECYCLE"])
            records = prior["read"](ROOT / snapshot.directory, "public-clocks.csv", snapshot.public_clocks)
            totals = clocks["compare"](rows, records, saved)
            if retained_records is not None:
                changes = clocks["paired_changes"](old, retained_records, rows, records)
            if snapshot.revision in workflow_trials:
                assert changes is not None
                assert workflow_improved(changes) == (snapshot.disposition == "workflow")
                print("Complete workflow", snapshot.revision[:9], "change across 489", changes["all"].delta[5])
            if snapshot.disposition != "drop":
                retained = snapshot.revision, totals
        check_work(prior, rows, before, work)
        check_local_read_gaps(ROOT / snapshot.directory, rows, work)
        check_dictionary_masks(prior["read"], ROOT / snapshot.directory, old, rows, work)
        check_source_reuse(prior["read"], ROOT / snapshot.directory, old, rows, work)
        check_window_trials(ROOT / snapshot.directory, rows)
        if snapshot.revision in DECLARATION_TRIALS:
            check_declarations(prior["read"], ROOT / snapshot.directory, baseline, current, old, rows,
                               retained_records, records, changes)
        if snapshot.ranked_formats:
            check_ranked_formats(rows, work, snapshot.ranked_formats)
        if snapshot.surfaces:
            check_audits(prior["read"], ROOT / snapshot.directory, snapshot, current, rows)
        if snapshot.operator_work:
            operators = prior["read"](ROOT / snapshot.directory, "operator-work.csv", snapshot.operator_work)
            check_operator_work(rows, old, work, operators)
            if snapshot.disposition:
                join_totals = check_matched_join_demands(rows, work, operators)
            if snapshot.directory == "native-requests-join-output-2026-12-15":
                check_join_and_order_changes(rows, work, operators)
            elif snapshot.directory == "native-requests-integer-ranges-2026-12-16":
                assert previous_operators is not None
                check_range_changes(rows, work, previous_operators, operators)
            if snapshot.disposition != "drop":
                previous_operators = operators
        history.append((snapshot.revision, rows))
        if ROOT / snapshot.directory == directory:
            break
        # Preserve a losing trial as evidence. The next comparison
        # must still start from the last retained implementation.
        if snapshot.disposition == "drop":
            continue
        retained_records = records
        baseline, digest, old = current, snapshot.manifest, rows
        before = [w for w in work if w["side"] == "current"]
    else:
        raise SystemExit(f"Unknown request snapshot {directory.name}")
    if snapshot.disposition:
        print("Measured trial", snapshot.revision[:9], snapshot.disposition)
    print("Verified 489 native slots, 318 archived partners and", sum(int(r["rows"]) for r in rows), "rows")
    for role in ("matched", "prepared"):
        group = [r for r in rows if r["role"] == role]
        prior["report"](role, group)
        for field in ("format", "family"):
            for value in sorted({r[field] for r in group}):
                prior["report"](value, [r for r in group if r[field] == value])
        prior["report"]("all joins", [r for r in group if r["family"] in ("joins", "multiway_joins")])
    engine_decisions(history, workflow_trials)
    if snapshot.public_clocks:
        print("Measured build", snapshot.revision[:9], "seconds per 159 requests in each column")
        print(clocks["table"](totals))
        if retained and retained[0] != snapshot.revision:
            print("Retained build", retained[0][:9], "seconds per 159 requests in each column")
            print(clocks["table"](retained[1]))
    if snapshot.disposition:
        retained_breakdown(history)
        common_slowdowns(history)
        print("25 joins, matches per format", join_totals[0],
              "logical checks (Parquet, IPC, prepared Vortex)", *join_totals[1:])
    work_breakdown(prior, rows, work)
    source_work(rows, work)


if __name__ == "__main__":
    verify(ROOT / SERIES[-1].directory)
