---
layout: default
title: Etoposide
parent: Model Prediction Only (L5)
nav_order: 188
drugbank_id: DB00773
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "ETOPOSIDE"
predicted_indications: ["well-differentiated fetal adenocarcinoma of the lung", "primary pulmonary lymphoma", "pulmonary blastoma", "Ewing sarcoma", "botryoid-type embryonal rhabdomyosarcoma of the vagina", "rhabdomyosarcoma (disease)", "embryonal extrahepatic bile duct rhabdomyosarcoma", "parameningeal embryonal rhabdomyosarcoma", "extrahepatic bile duct rhabdomyosarcoma", "prostate embryonal rhabdomyosarcoma"]
description: "Etoposide: predicted new indication Well-differentiated fetal adenocarcinoma of the lung (evidence level L5). In New Zealand: 6 Pharmac Schedule items"
---

# Etoposide
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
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

## Etoposide: Well-differentiated fetal adenocarcinoma of the lung
{: .text-alpha }

## One-Sentence Summary

Etoposide is a topoisomerase II inhibitor chemotherapy originally used for small cell lung carcinoma and testicular germ cell tumours (including seminoma, yolk sac tumour and teratoma).
The TxGNN model's top-ranked prediction is well-differentiated fetal adenocarcinoma of the lung, but the best-supported prediction is **Ewing sarcoma**, with **33 clinical trials** and **19 publications** (including several randomised phase 3 trials) currently supporting this direction.
This report uses Ewing sarcoma as the lead indication because the top-ranked prediction has only a single case report and no registered trials.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Well-differentiated fetal adenocarcinoma of the lung |
| TxGNN Prediction Score | 0.9994 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Recommended Decision | Proceed with Guardrails |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for etoposide: "Etoposide causes the induction of DNA strand breaks by an interaction with DNA-topoisomerase II or the formation of free radicals, leading to cell cycle arrest, primarily at the G2 stage of the cell cycle, and cell death." ([DailyMed: Avopef (etoposide) prescribing information, AVYXA Pharma, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=acc1e443-ef7b-486f-a638-710a20e81059), label version 2026-10-07; accessed 2026-11-19.) Based on known pharmacology, etoposide inhibits topoisomerase II, causing DNA double-strand breaks in rapidly dividing tumour cells. Its efficacy in small cell lung carcinoma and germ cell tumours is established.

Ewing sarcoma is a highly proliferative paediatric and young-adult bone and soft-tissue cancer that is notably sensitive to genotoxic agents such as etoposide. Ifosfamide plus etoposide (IE), alternating with vincristine, doxorubicin and cyclophosphamide (VDC), is an established regimen supported by randomised phase 3 trials and consensus guidance. A 2018 mechanistic paper reports that EWS-FLI1 causes R-loops and blocks BRCA1 repair, which may explain this sensitivity.

A similar rationale applies to rhabdomyosarcoma (rank 6, also L1), where ifosfamide/etoposide has shown activity in metastatic and intermediate-risk disease. The remaining predictions are weaker. Most rest on case reports (pulmonary blastoma, fetal adenocarcinoma, vaginal and prostate rhabdomyosarcoma) or have no direct evidence (the two bile duct rhabdomyosarcomas). The primary pulmonary lymphoma prediction is supported only by literature on other lymphoma subtypes.

## Clinical Trial Evidence

Selected from 33 registered trials for Ewing sarcoma (most are multi-drug regimens containing etoposide, so etoposide-specific effects cannot be separated).

| Trial Number | Phase | Status | Enrollment | Key Findings |
|---------|------|------|------|---------|
| [NCT00020566](https://clinicaltrials.gov/study/NCT00020566) | Phase 3 | Unknown | 1200 | EURO-E.W.I.N.G.99: chemotherapy with or without radiotherapy/surgery in Ewing sarcoma |
| [NCT00006734](https://clinicaltrials.gov/study/NCT00006734) | Phase 3 | Completed | 587 | Interval-compressed chemotherapy in Ewing sarcoma and related tumours |
| [NCT01231906](https://clinicaltrials.gov/study/NCT01231906) | Phase 3 | Completed | 642 | Adding vincristine-topotecan-cyclophosphamide to standard five-drug chemotherapy (including etoposide) in non-metastatic Ewing sarcoma |
| [NCT02306161](https://clinicaltrials.gov/study/NCT02306161) | Phase 3 | Active, not recruiting | 312 | Ganitumab added to multiagent chemotherapy (including etoposide) in metastatic Ewing sarcoma |
| [NCT02063022](https://clinicaltrials.gov/study/NCT02063022) | Phase 3 | Completed | 278 | Dose intensification vs standard treatment in non-metastatic Ewing sarcoma |
| [NCT00002516](https://clinicaltrials.gov/study/NCT00002516) | Phase 3 | Unknown | N/A | EICESS 92: randomised comparison of chemotherapy regimens in Ewing sarcoma |
| [NCT02727387](https://clinicaltrials.gov/study/NCT02727387) | Phase 2 | Completed | 155 | High-dose chemotherapy, radiotherapy and consolidation in metastatic Ewing sarcoma |
| [NCT00002643](https://clinicaltrials.gov/study/NCT00002643) | Phase 2 | Completed | 130 | Intensive therapy with growth factor support in metastatic Ewing tumour |
| [NCT00002466](https://clinicaltrials.gov/study/NCT00002466) | Phase 2 | Completed | N/A | Combination chemotherapy including etoposide and ifosfamide, then resection and radiotherapy, in Ewing sarcoma/PNET |
| [NCT00002898](https://clinicaltrials.gov/study/NCT00002898) | Phase 3 | Completed | 400 | MMT 95: randomised chemotherapy in childhood soft tissue sarcoma (partial Ewing-type coverage) |

Several other registered trials are small, terminated or withdrawn. For rhabdomyosarcoma, NCT00003052 (a phase 3 trial of etoposide + ifosfamide + doxorubicin, 340 patients) is the most relevant.

<!-- review:begin nz-lic-20261106-etoposide-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All six licences are valid, and no approved indication text is available." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-etoposide-1 -->

<!-- review:begin nz-lic-20261106-etoposide-2 -->

> **Review correction (2026-11-06)**: Originally stated: "A sixth licence (2207613, Baxter, Inj 1 mg of etoposide base for ECP) is also cancelled." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-etoposide-2 -->

<!-- review:begin nz-ct-20261224-etoposide-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name etoposide and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| Ewing sarcoma | [NCT01231906](https://clinicaltrials.gov/study/NCT01231906) | Phase 3 | Completed | 642 | 2010-11-24 | 2025-12-31 |
| Ewing sarcoma | [NCT02306161](https://clinicaltrials.gov/study/NCT02306161) | Phase 3 | Active Not Recruiting | 312 | 2014-12-12 | 2027-09-16 |
| Ewing sarcoma | [NCT00876031](https://clinicaltrials.gov/study/NCT00876031) | Phase 3 | Completed | 195 | 2009-07-01 | 2022-06-30 |
| Ewing sarcoma | [NCT06820957](https://clinicaltrials.gov/study/NCT06820957) | Phase 2/3 | Terminated | 2 | 2025-11-10 | 2026-09-22 |
| Ewing sarcoma | [NCT00334867](https://clinicaltrials.gov/study/NCT00334867) | Phase 3 | Withdrawn | – | 2005-12 | – |
| Ewing sarcoma | [NCT02574728](https://clinicaltrials.gov/study/NCT02574728) | Phase 2 | Active Not Recruiting | 46 | 2015-06 | 2026-06 |
| Ewing sarcoma | [NCT00003657](https://clinicaltrials.gov/study/NCT00003657) | Phase 2 | Completed | 24 | 1998-07 | 2002-06 |
| Ewing sarcoma | [NCT00788125](https://clinicaltrials.gov/study/NCT00788125) | Phase 1/2 | Terminated | 7 | 2008-09-03 | 2022-07-30 |
| Ewing sarcoma | [NCT00014313](https://clinicaltrials.gov/study/NCT00014313) | Phase 2 | Terminated | 3 | 2001-01 | – |
| Ewing sarcoma | [NCT04530487](https://clinicaltrials.gov/study/NCT04530487) | Phase 2 | Terminated | 1 | 2020-08-19 | 2024-08-26 |
| Ewing sarcoma | [NCT00002466](https://clinicaltrials.gov/study/NCT00002466) | Phase 2 | Completed | N/A | 1990-05 | 2005-05 |
| Ewing sarcoma | [NCT00002854](https://clinicaltrials.gov/study/NCT00002854) | Phase 1 | Completed | 33 | 1994-12 | 2015-08 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 12 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-etoposide-1 -->

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [12594313](https://pubmed.ncbi.nlm.nih.gov/12594313/) | 2003 | RCT | N Engl J Med | Adding ifosfamide and etoposide to standard chemotherapy in newly diagnosed Ewing sarcoma/PNET of bone |
| [36522207](https://pubmed.ncbi.nlm.nih.gov/36522207/) | 2022 | RCT (Phase 3) | Lancet | EE2012: comparison of two chemotherapy regimens in newly diagnosed Ewing sarcoma |
| [36669140](https://pubmed.ncbi.nlm.nih.gov/36669140/) | 2023 | RCT (Phase 3) | J Clin Oncol | Ganitumab with interval-compressed chemotherapy in metastatic Ewing sarcoma |
| [23091096](https://pubmed.ncbi.nlm.nih.gov/23091096/) | 2012 | RCT | J Clin Oncol | Interval-compressed chemotherapy (alternating VDC and IE) in localised Ewing sarcoma |
| [31952545](https://pubmed.ncbi.nlm.nih.gov/31952545/) | 2020 | RCT protocol | Trials | EURO EWING 2012 protocol |
| [37403815](https://pubmed.ncbi.nlm.nih.gov/37403815/) | 2023 | Consensus guideline | Cancer | National Ewing Sarcoma Tumor Board management recommendations |
| [26304893](https://pubmed.ncbi.nlm.nih.gov/26304893/) | 2015 | Review | J Clin Oncol | Current management and collaborative approaches in Ewing sarcoma |
| [39713774](https://pubmed.ncbi.nlm.nih.gov/39713774/) | 2024 | Retrospective (33 patients) | Sarcoma | Oral etoposide in relapsed/refractory Ewing sarcoma in adolescents and adults |
| [29513652](https://pubmed.ncbi.nlm.nih.gov/29513652/) | 2018 | Mechanistic study | Nature | EWS-FLI1 causes R-loops and blocks BRCA1 repair, linked to sensitivity to etoposide |
| [11846301](https://pubmed.ncbi.nlm.nih.gov/11846301/) | 2001 | Clinical trial | J Pediatr Hematol Oncol | Ifosfamide + etoposide superior to vincristine + melphalan in metastatic rhabdomyosarcoma |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 332704 | Vepesid | Etoposide | Cap 100 mg | Yes |
| 332690 | Vepesid | Etoposide | Cap 50 mg | Yes |
| 2204118 | Baxter | Etoposide | Inj 1 mg for ECP | Yes |
| 2480913 | Rex Medical | Etoposide | Inj 20 mg per ml, 5 ml vial | Yes |
| 2207613 | Baxter | Etoposide phosphate | Inj 1 mg (of etoposide base) for ECP | Yes |
| 493953 | Etopophos | Etoposide phosphate | Inj 100 mg (of etoposide base) | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-etoposide-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Vepesid, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> VEPESID is indicated in the treatment of:
> Small Cell Lung Cancer - VEPESID Capsules in combination with other approved chemotherapeutic agents as first-line treatment in patients with small cell lung cancer.

Source: [Vepesid — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/Vepesidcapinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 332690; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-etoposide-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (topoisomerase II inhibitor) |
| Emetogenicity Classification | Low to moderate (general drug-class knowledge; please verify against the package insert) |
| Monitoring Items | Complete blood count with differential, liver and renal function |
| Handling Protection | Must follow cytotoxic drug handling regulations |

<!-- review:begin nz-pk-20261224-etoposide-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for etoposide. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "On intravenous administration, the disposition of etoposide is best described as a biphasic process with a distribution half-life of about 1.5 hours and terminal elimination half-life ranging from 4 to 11 hours. Total body clearance values range from 33 mL/min to 48 mL/min or 16 mL/min/m 2 to 36 mL/min/m 2 and, like the terminal elimination half-life, are independent of dose over a range 100 mg/m 2 to 600 mg/m 2. Over the same dose range, the areas under the plasma concentration vs. time curves (AUC) and the maximum plasma concentration (C max ) values increase linearly with dose." |

Source: [DailyMed: etoposide prescribing information, Mylan Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=508a418e-985f-4208-9324-2230655bb5c2), label version 2016-04-19; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-etoposide-1 -->

## Safety Considerations

- **Contraindications / risk conditions (not label text)**: thrombocytopenia, neutropenia, agranulocytosis, anaemia (including macrocytic), leukopenia, interstitial lung disease, pulmonary fibrosis, impaired renal function, acidosis/metabolic acidosis and drug-induced liver injury.
- **Drug Interactions**: 100 interactions were identified. Moderate-level examples include aprepitant, rolapitant, metronomidazole, tinidazole, eliglustat, rosuvastatin and simvastatin. Levofloxacin is minor. Others (e.g. cimetidine, pantoprazole, morphine, doxycycline) have an unknown severity level. A full interaction review is needed before use.
- Guardrails noted for the Ewing sarcoma regimen: myelosuppression, secondary leukaemia risk, cumulative dose and DDI review.

Package insert warnings and contraindications were not available. Please refer to the package insert for complete safety information.

## Conclusion and Next Steps

**Decision: Proceed with Guardrails** (for Ewing sarcoma and rhabdomyosarcoma). **Hold** for the other predictions, including the rank 1 prediction (fetal adenocarcinoma of the lung), which has no registered trials and only one case report.

**Rationale:**
- Randomised phase 3 trials and consensus guidance support etoposide-containing regimens (IE alternating with VDC) in Ewing sarcoma. Because these are combination regimens, the independent contribution of etoposide is not isolated.
- Etoposide is already established oncology practice, so this is largely a confirmation of existing use rather than a new finding.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Mechanism of action data from DrugBank
- A myelosuppression and secondary malignancy monitoring plan, plus a full DDI review
- For the lower-ranked predictions, disease-specific trial or cohort data before any further consideration

<!-- review:begin nz-lic-20261106-etoposide-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Mechanism of action data from DrugBank / Confirmation of local supply or licensing, since all six New Zealand licences are valid" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-etoposide-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All six licences are valid, and no approved indication text is available" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "A sixth licence (2207613, Baxter, Inj 1 mg of etoposide base for ECP) is also cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Confirmation of local supply or licensing, since all six New Zealand licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Avopef (etoposide) prescribing information, AVYXA Pharma, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=acc1e443-ef7b-486f-a638-710a20e81059) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: etoposide prescribing information, Mylan Pharmaceuticals Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=508a418e-985f-4208-9324-2230655bb5c2) |
| 2026-12-24 | Registered trials for the predicted indications listed (12 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Vepesid added as a quotation | Added a sourced section | [Vepesid — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/Vepesidcapinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

