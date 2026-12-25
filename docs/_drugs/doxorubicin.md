---
layout: default
title: Doxorubicin
parent: High Evidence (L1-L2)
nav_order: 167
drugbank_id: DB00997
evidence_level: L1
indication_count: 8
last_modified_at: 2026-11-24
description: "Doxorubicin: predicted new indication Ewing sarcoma (evidence level L1). Approved use: Acute lymphoblastic leukaemia, Hodgkin lymphoma, non-Hodgkin lymphoma…"
monitor_inn: "Doxorubicin"
predicted_indications: ["Ewing sarcoma", "well-differentiated fetal adenocarcinoma of the lung", "primary pulmonary lymphoma", "pulmonary blastoma", "monocytic leukemia", "botryoid-type embryonal rhabdomyosarcoma of the vagina", "parameningeal embryonal rhabdomyosarcoma", "rhabdomyosarcoma (disease)"]
---

# Doxorubicin
{: .fs-9 }

Evidence Level: **L1** | Predicted Indications: **8** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Doxorubicin: From Lymphoma and Leukaemia to Ewing Sarcoma
{: .text-alpha }

## One-Sentence Summary

Doxorubicin is an anthracycline chemotherapy drug, originally used for lymphomas (Hodgkin and non-Hodgkin) and acute lymphoblastic leukaemia.
The TxGNN model predicts it may be effective for **Ewing sarcoma**,
with **29 clinical trials** and **20 publications** currently supporting this direction, including several large Phase 3 randomised trials in which doxorubicin is part of the standard regimen.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Acute lymphoblastic leukaemia, Hodgkin lymphoma, non-Hodgkin lymphoma, mantle cell lymphoma, Langerhans cell histiocytosis (no approved indication text is available from New Zealand licences) |
| Predicted New Indication | Ewing sarcoma |
| TxGNN Prediction Score | 0.9990 |
| Evidence Level | L1 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (7 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 7 |
| Recommended Decision | Proceed with Guardrails |

## Why is This Prediction Reasonable?

Doxorubicin is a topoisomerase II inhibitor and DNA intercalator. It acts on rapidly dividing tumour cells, and its pharmacological target in the data compiled for this report is DNA topoisomerase II alpha (TOP2A). This description is based on the mechanistic rationale compiled for the report. According to the Mechanism of Action section of the US FDA-approved prescribing information for doxorubicin: "The cytotoxic effect of doxorubicin hydrochloride on malignant cells and its toxic effects on various organs are thought to be related to nucleotide base intercalation and cell membrane lipid binding activities of doxorubicin. Intercalation inhibits nucleotide replication and action of DNA and RNA polymerases." ([DailyMed: Oxderys (doxorubicin hydrochloride) prescribing information, Avyxa Pharma, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=f280fb2e-5070-46e1-a4ed-ba191359cedd), label version 2026-11-12; accessed 2026-11-19.)

Doxorubicin is already used in lymphoma and leukaemia regimens, and it is a backbone of the VDC/IE regimen for Ewing sarcoma (vincristine, doxorubicin and cyclophosphamide, alternating with ifosfamide and etoposide). Ewing sarcoma is a fast-growing cancer of bone and soft tissue, mainly in children, adolescents and young adults. Cytotoxic drugs that damage DNA in dividing cells are therefore mechanistically suitable.

Note that for Ewing sarcoma, doxorubicin is already part of standard multi-agent therapy. The prediction is thus supported more by established clinical practice than by a new, doxorubicin-specific signal. Most trials test the whole regimen rather than doxorubicin alone.

## Clinical Trial Evidence

The data include 29 trials. The most relevant ones are listed below (up to 10, prioritising Phase 3 and directly relevant trials).

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00006734](https://clinicaltrials.gov/study/NCT00006734) | Phase 3 | Completed | 587 | Interval-compressed chemotherapy intensification in Ewing sarcoma and related tumours |
| [NCT00020566](https://clinicaltrials.gov/study/NCT00020566) | Phase 3 | Unknown | 1200 | EURO-E.W.I.N.G.99: chemotherapy with or without radiotherapy, surgery or stem cell transplantation |
| [NCT01231906](https://clinicaltrials.gov/study/NCT01231906) | Phase 3 | Completed | 642 | Adding vincristine-topotecan-cyclophosphamide to standard 5-drug therapy (including doxorubicin) in non-metastatic Ewing sarcoma |
| [NCT02063022](https://clinicaltrials.gov/study/NCT02063022) | Phase 3 | Completed | 278 | Dose intensification versus standard treatment in non-metastatic Ewing sarcoma |
| [NCT02306161](https://clinicaltrials.gov/study/NCT02306161) | Phase 3 | Active, not recruiting | 312 | Ganitumab added to multi-agent chemotherapy (including doxorubicin) in metastatic Ewing sarcoma |
| [NCT00002516](https://clinicaltrials.gov/study/NCT00002516) | Phase 3 | Unknown | N/A | EICESS 92: comparison of combination chemotherapy regimens plus surgery and radiotherapy |
| [NCT00038142](https://clinicaltrials.gov/study/NCT00038142) | Phase 2 | Terminated | 46 | VAC with dexrazoxane, with or without ImmTher, in high-risk Ewing sarcoma; terminated early |
| [NCT00003667](https://clinicaltrials.gov/study/NCT00003667) | Phase 2 | Completed | N/A | Randomised VAC with dexrazoxane, with or without ImmTher, in newly diagnosed high-risk Ewing sarcoma |
| [NCT00002466](https://clinicaltrials.gov/study/NCT00002466) | Phase 2 | Completed | N/A | Cyclophosphamide, doxorubicin, vincristine, etoposide and ifosfamide followed by surgery and radiotherapy in peripheral primitive neuroectodermal tumours and Ewing sarcoma |
| [NCT06820957](https://clinicaltrials.gov/study/NCT06820957) | Phase 2/3 | Terminated | 2 | VIrR added to VDC/IE in metastatic Ewing sarcoma; terminated with very small enrolment |

Several of these are regimen-level trials, so they show doxorubicin as part of an effective combination rather than isolating its own contribution. Some of the larger trials (for example the EURO-E.W.I.N.G.99 and EICESS 92 studies) did not have a relevance grade assigned in the compiled data.

<!-- review:begin nz-ct-20261224-doxorubicin-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name doxorubicin and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| Ewing sarcoma | [NCT01231906](https://clinicaltrials.gov/study/NCT01231906) | Phase 3 | Completed | 642 | 2010-11-24 | 2025-12-31 |
| Ewing sarcoma | [NCT02306161](https://clinicaltrials.gov/study/NCT02306161) | Phase 3 | Active Not Recruiting | 312 | 2014-12-12 | 2027-09-16 |
| Ewing sarcoma | [NCT06820957](https://clinicaltrials.gov/study/NCT06820957) | Phase 2/3 | Terminated | 2 | 2025-11-10 | 2026-09-22 |
| Ewing sarcoma | [NCT00334867](https://clinicaltrials.gov/study/NCT00334867) | Phase 3 | Withdrawn | – | 2005-12 | – |
| Ewing sarcoma | [NCT01095926](https://clinicaltrials.gov/study/NCT01095926) | Phase 2 | Completed | 101 | 2010-05 | 2013-05 |
| Ewing sarcoma | [NCT00038142](https://clinicaltrials.gov/study/NCT00038142) | Phase 2 | Terminated | 46 | 1997-11 | 2016-03 |
| Ewing sarcoma | [NCT00949325](https://clinicaltrials.gov/study/NCT00949325) | Phase 1/2 | Completed | 24 | 2009-09 | 2012-09 |
| Ewing sarcoma | [NCT00002601](https://clinicaltrials.gov/study/NCT00002601) | Phase 2 | Completed | 13 | 1994-09 | 2014-09 |
| Ewing sarcoma | [NCT00544778](https://clinicaltrials.gov/study/NCT00544778) | Phase 2 | Terminated | 7 | 2001-08 | – |
| Ewing sarcoma | [NCT01313884](https://clinicaltrials.gov/study/NCT01313884) | Phase 2 | Terminated | 3 | 2011-05 | 2014-07 |
| Ewing sarcoma | [NCT00002466](https://clinicaltrials.gov/study/NCT00002466) | Phase 2 | Completed | N/A | 1990-05 | 2005-05 |
| Ewing sarcoma | [NCT00003667](https://clinicaltrials.gov/study/NCT00003667) | Phase 2 | Completed | N/A | 1998-09 | 2000-08 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 12 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-doxorubicin-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [12594313](https://pubmed.ncbi.nlm.nih.gov/12594313/) | 2003 | RCT | N Engl J Med | Adding ifosfamide and etoposide to standard chemotherapy (including doxorubicin) in newly diagnosed Ewing sarcoma and primitive neuroectodermal tumour of bone |
| [36522207](https://pubmed.ncbi.nlm.nih.gov/36522207/) | 2022 | RCT | Lancet | EE2012: open-label Phase 3 comparison of the two standard European and US chemotherapy regimens |
| [36669140](https://pubmed.ncbi.nlm.nih.gov/36669140/) | 2023 | RCT | J Clin Oncol | Ganitumab with interval-compressed chemotherapy in newly diagnosed metastatic Ewing sarcoma (COG AEWS1221) |
| [23091096](https://pubmed.ncbi.nlm.nih.gov/23091096/) | 2012 | RCT | J Clin Oncol | Interval-compressed chemotherapy in localised Ewing sarcoma (COG) |
| [31952545](https://pubmed.ncbi.nlm.nih.gov/31952545/) | 2020 | RCT protocol | Trials | EURO EWING 2012 protocol comparing two induction/consolidation regimens |
| [37403815](https://pubmed.ncbi.nlm.nih.gov/37403815/) | 2023 | Review | Cancer | Consensus recommendations from the National Ewing Sarcoma Tumor Board |
| [26304893](https://pubmed.ncbi.nlm.nih.gov/26304893/) | 2015 | Review | J Clin Oncol | Current management of Ewing sarcoma and future collaborative approaches |
| [1833556](https://pubmed.ncbi.nlm.nih.gov/1833556/) | 1991 | Dose-intensity analysis | J Natl Cancer Inst | Doxorubicin dose intensity in relation to response and outcome in osteogenic and Ewing sarcoma |
| [30231396](https://pubmed.ncbi.nlm.nih.gov/30231396/) | 2018 | Review | ASCO Educ Book | Predicting and preventing anthracycline-related cardiotoxicity |
| [37651654](https://pubmed.ncbi.nlm.nih.gov/37651654/) | 2023 | Long-term follow-up | J Clin Oncol | Long-term outcomes of interval-compressed chemotherapy in localised Ewing sarcoma (COG AEWS0031) |

## New Zealand Market Information

No approved indication text is available for these licences.

<!-- review:begin nz-lic-20261106-doxorubicin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All 7 New Zealand licences for single-agent doxorubicin have been cancelled, so there is currently no marketed doxorubicin product. No approved indication text is available for these licences." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-doxorubicin-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2204185 | Baxter | Doxorubicin hydrochloride | Inj 1 mg for ECP | Yes |
| 2224100 | Doxorubicin Ebewe | Doxorubicin hydrochloride | Inj 2 mg per ml, 100 ml vial | Yes |
| 2427214 | Arrow-Doxorubicin | Doxorubicin hydrochloride | Inj 2 mg per ml, 100 ml vial | Yes |
| 2730138 | Adriamycin | Doxorubicin hydrochloride | Inj 2 mg per ml, 100 ml vial | Yes |
| 2224089 | Doxorubicin Ebewe | Doxorubicin hydrochloride | Inj 2 mg per ml, 25 ml vial | Yes |
| 2427222 | Arrow-Doxorubicin | Doxorubicin hydrochloride | Inj 2 mg per ml, 25 ml vial | Yes |
| 2224070 | Doxorubicin Ebewe | Doxorubicin hydrochloride | Inj 2 mg per ml, 5 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-doxorubicin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Doxorubicin Ebewe, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Doxorubicin has been used successfully to produce regression in neoplastic conditions, e.g.
> acute leukaemia, Wilms' tumour, neuroblastoma, soft tissue and bone sarcomas, breast carcinoma, lymphomas of both Hodgkin's and non-Hodgkin's type, bronchogenic (lung) carcinoma, thyroid carcinoma, hepatomas and ovarian carcinoma etc. The main antitumour activities are listed in Table 1.

Source: [Doxorubicin Ebewe — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/doxorubicinEbeweinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2224070; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-doxorubicin-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (anthracycline; topoisomerase II inhibitor and DNA intercalator) |
| Myelosuppression Risk | High (the compiled safety data link doxorubicin to neutropenia, leukopenia, thrombocytopenia and anaemia as conditions of concern) |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | CBC with differential, liver function (including bilirubin), cardiac function (cumulative anthracycline cardiotoxicity requires monitoring) |
| Handling Protection | Must follow cytotoxic drug handling regulations |

Dexrazoxane has been studied as a cardioprotectant in Ewing sarcoma regimens containing doxorubicin.

<!-- review:begin nz-pk-20261224-doxorubicin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for doxorubicin (listed in the United States as doxorubicin hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "Steady-state distribution volume ranges from 809 to 1214 L/m 2. Binding of doxorubicin and its major metabolite, doxorubicinol, to plasma proteins is about 75% and is independent of plasma concentration of doxorubicin up to 1.1 mcg/mL." |
| Metabolism | "Enzymatic reduction at the 7 position and cleavage of the daunosamine sugar yields aglycones which are accompanied by free radical formation, the local production of which may contribute to the cardiotoxic activity of doxorubicin hydrochloride. Disposition of doxorubicinol in patients is formation rate limited, with the terminal half-life of doxorubicinol being similar to doxorubicin." |
| Excretion | "Plasma clearance is in the range 324 to 809 mL/min/m 2 and is predominately by metabolism and biliary excretion. Approximately 40% of the dose appears in the bile in 5 days, while only 5 to 12% of the drug and its metabolites appear in the urine during the same time period." |

Source: [DailyMed: doxorubicin hydrochloride prescribing information, Mylan Institutional LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5f71f79a-4f14-472d-b982-e28c3ce8f972), label version 2022-07-01; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-doxorubicin-1 -->

## Safety Considerations

- **Contraindication-related conditions (from the knowledge graph, not label text)**: liver failure, liver disease, hyperbilirubinaemia, heart disease, cardiomyopathy, congestive heart failure, heart conduction disease, sudden cardiac arrest, neutropenia, leukopenia, thrombocytopenia, anaemia, agranulocytosis, and infectious or fungal disease. These come from a knowledge graph and should be confirmed against the official package insert.
- **Drug interactions**: no drug-drug interactions were identified. The only interaction record is pharmacological, listing DNA topoisomerase II alpha (TOP2A) as the molecular target.

For label-based warnings and contraindications, please refer to the package insert, which could not be obtained for this report.

## Conclusion and Next Steps

**Decision: Proceed with Guardrails**

**Rationale:**
Multiple completed Phase 3 randomised trials and several RCT publications place doxorubicin within standard multi-agent therapy for Ewing sarcoma (evidence level L1). However, the evidence supports the combination regimen rather than doxorubicin alone.

<!-- review:begin nz-lic-20261106-doxorubicin-2 -->

> **Review correction (2026-11-06)**: Originally stated: "However, the evidence supports the combination regimen rather than doxorubicin alone, and no doxorubicin product is currently licensed in New Zealand." Removed: it conflicted with the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-doxorubicin-2 -->

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking data gap for safety screening)
- Detailed mechanism of action data from the drug database
- Confirmation of access to a licensed or unapproved-medicine supply route in New Zealand
- A cardiac monitoring plan covering cumulative anthracycline dose and cardioprotection (such as dexrazoxane)
- Clarification of doxorubicin's own contribution within the VDC/IE regimen

<!-- review:begin nz-lic-20261106-doxorubicin-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Confirmation of access to a licensed or unapproved-medicine supply route in New Zealand, although the drug is marketed, with 7 valid licences of 7" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-doxorubicin-3 -->

## Other Predicted Indications

The other predicted indications are weaker or less directly supported.

| Rank | Predicted Indication | TxGNN Score | Evidence Level | Decision |
|------|------|------|------|------|
| 2 | Well-differentiated fetal adenocarcinoma of the lung | 0.9986 | L5 | Hold |
| 3 | Primary pulmonary lymphoma | 0.9985 | L4 | Hold |
| 4 | Pulmonary blastoma | 0.9985 | L3 | Research Question |
| 6 | Monocytic leukaemia | 0.9974 | L4 | Hold |
| 7 | Botryoid-type embryonal rhabdomyosarcoma of the vagina | 0.9972 | L5 | Hold |
| 8 | Parameningeal embryonal rhabdomyosarcoma | 0.9971 | L5 | Hold |
| 9 | Rhabdomyosarcoma | 0.9970 | L1 | Research Question |
| 10 | Ganglioneuroblastoma | 0.9970 | L4 | Hold |

Rhabdomyosarcoma has large Phase 3 trials in soft tissue sarcoma, but these are mostly adult or non-rhabdomyosarcoma populations, so direct evidence is less certain. Pleuropulmonary blastoma has an ongoing Phase 3 trial (NCT06647953) without results yet.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All 7 New Zealand licences for single-agent doxorubicin have been cancelled, so there is currently no marketed doxorubicin product" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "and no doxorubicin product is currently licensed in New Zealand" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "although the drug is marketed, with 7 valid licences of 7" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism of action data from the drug database is not available, so this description is based on the mechanistic rationale compiled for the report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt (revised 2026-11-20; earlier version kept in the record) | [DailyMed: Oxderys (doxorubicin hydrochloride) prescribing information, Avyxa Pharma, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=f280fb2e-5070-46e1-a4ed-ba191359cedd) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: doxorubicin hydrochloride prescribing information, Mylan Institutional LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=5f71f79a-4f14-472d-b982-e28c3ce8f972) |
| 2026-12-24 | Registered trials for the predicted indications listed (12 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Doxorubicin Ebewe added as a quotation | Added a sourced section | [Doxorubicin Ebewe — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/doxorubicinEbeweinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

