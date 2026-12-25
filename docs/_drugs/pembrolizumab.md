---
layout: default
title: Pembrolizumab
parent: Model Prediction Only (L5)
nav_order: 355
evidence_level: L5
indication_count: 9
last_modified_at: 2026-11-24
monitor_inn: "PEMBROLIZUMAB"
predicted_indications: ["fibromatosis, gingival", "inclusion body myopathy with early-onset Paget disease with or without frontotemporal dementia", "hamartoma of lung", "fibroma of lung", "lung benign neoplasm", "ovarioleukodystrophy", "pulmonary sulcus neoplasm", "lung germ cell tumor", "Leukomelanoderma-infantilism-intellectual disability-hypodontia-hypotrichosis syndrome"]
description: "Pembrolizumab: predicted new indication Fibromatosis, gingival (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Pembrolizumab
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **9** 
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

## Pembrolizumab: Fibromatosis, gingival
{: .text-alpha }

## One-Sentence Summary

Pembrolizumab is a PD-1 immune checkpoint inhibitor, originally used to treat non-small cell lung cancer and metastatic melanoma.
The TxGNN model predicts it may be effective for **gingival fibromatosis** (score 0.9940), but **no clinical trials and no publications** support this prediction.
The result is a computational signal only, and it should not be treated as evidence of benefit.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Fibromatosis, gingival |
| TxGNN Prediction Score | 0.9940 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for pembrolizumab: "Binding of the PD-1 ligands, PD-L1 and PD-L2, to the PD-1 receptor found on T cells, inhibits T cell proliferation and cytokine production. Upregulation of PD-1 ligands occurs in some tumors and signaling through this pathway can contribute to inhibition of active T-cell immune surveillance of tumors. […] Pembrolizumab is a monoclonal antibody that binds to the PD-1 receptor and blocks its interaction with PD-L1 and PD-L2, releasing PD-1 pathway-mediated inhibition of the immune response, including the anti-tumor immune response." ([DailyMed: Keytruda (pembrolizumab) prescribing information, Merck Sharp & Dohme LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9333c79b-d487-4538-a9f0-71b91a02b287), label version 2026-10-16; accessed 2026-11-19.) From the pharmacology data, pembrolizumab is an antibody that binds the PD-1 receptor (PDCD1, CD279) on T cells. Blocking PD-1 releases the "brake" on T cells so they can attack tumour cells. It is approved in many cancers, including melanoma, lung cancer, head and neck cancer, Hodgkin lymphoma and others.

For gingival fibromatosis, no mechanistic link was identified. Gingival fibromatosis is a benign overgrowth of gum tissue, usually hereditary or drug-induced. It has no established relationship to the PD-1/PD-L1 pathway. The score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. Without trial or literature support, this prediction cannot be considered reasonable on current evidence.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

<!-- review:begin nz-ct-20261224-pembrolizumab-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name pembrolizumab and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| lung germ cell tumor | [NCT02628067](https://clinicaltrials.gov/study/NCT02628067) | Phase 2 | Active Not Recruiting | 1609 | 2015-12-18 | 2027-05-04 |
| lung germ cell tumor | [NCT04198766](https://clinicaltrials.gov/study/NCT04198766) | Phase 1/2 | Recruiting | 340 | 2019-12-10 | 2033-07 |
| lung germ cell tumor | [NCT04130516](https://clinicaltrials.gov/study/NCT04130516) | Phase 1/2 | Active Not Recruiting | 200 | 2019-10-21 | 2026-08-15 |
| lung germ cell tumor | [NCT02437136](https://clinicaltrials.gov/study/NCT02437136) | Phase 1/2 | Completed | 191 | 2015-08-26 | 2022-09-29 |
| lung germ cell tumor | [NCT07410676](https://clinicaltrials.gov/study/NCT07410676) | Phase 1/2 | Recruiting | 83 | 2026-02-01 | 2029-12-21 |
| lung germ cell tumor | [NCT02452424](https://clinicaltrials.gov/study/NCT02452424) | Phase 1/2 | Terminated | 78 | 2015-07-02 | 2018-10-12 |
| lung germ cell tumor | [NCT03637803](https://clinicaltrials.gov/study/NCT03637803) | Phase 1/2 | Terminated | 63 | 2019-01-10 | 2023-05-08 |
| lung germ cell tumor | [NCT05708950](https://clinicaltrials.gov/study/NCT05708950) | Phase 1/2 | Completed | 40 | 2023-03-03 | 2025-12-18 |
| lung germ cell tumor | [NCT03050060](https://clinicaltrials.gov/study/NCT03050060) | Phase 2 | Terminated | 21 | 2017-06-09 | 2020-07-12 |
| lung germ cell tumor | [NCT03474497](https://clinicaltrials.gov/study/NCT03474497) | Phase 1/2 | Active Not Recruiting | 18 | 2019-05-20 | 2026-02 |
| lung germ cell tumor | [NCT03901378](https://clinicaltrials.gov/study/NCT03901378) | Phase 2 | Withdrawn | – | 2019-10-02 | 2021-01-21 |
| lung germ cell tumor | [NCT04485013](https://clinicaltrials.gov/study/NCT04485013) | Phase 1 | Active Not Recruiting | 240 | 2020-07-14 | 2027-06-01 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 12 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-pembrolizumab-1 -->

## Literature Evidence

Currently no related literature available.

---

## New Zealand Market Information

Neither record contains approved indication text.

<!-- review:begin nz-lic-20261106-pembrolizumab-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Both New Zealand licences for pembrolizumab are cancelled. Neither record contains approved indication text." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-pembrolizumab-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2508427 | Baxter | Pembrolizumab | Inj 1 mg for ECP | Yes |
| 2547996 | Keytruda | Pembrolizumab | Inj 25 mg per ml, 4 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-lsmpc-20261225-pembrolizumab-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Keytruda, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Melanoma
> KEYTRUDA® (pembrolizumab) is indicated as monotherapy for the treatment of unresectable or metastatic melanoma in adults.

Source: [Keytruda — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/k/Keytruda.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2547996; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-pembrolizumab-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Immunotherapy (anti-PD-1 monoclonal antibody); not a conventional cytotoxic agent |
| Myelosuppression Risk | Please refer to the package insert warnings and precautions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Please refer to the package insert warnings and precautions. Immune-related adverse events (for example thyroid, liver, adrenal and pituitary function) are described in the literature. |
| Handling Protection | Please refer to the package insert warnings and precautions |

---

<!-- review:begin nz-pk-20261224-pembrolizumab-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for pembrolizumab. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "The geometric mean value (CV%) for volume of distribution at steady state is 6.0 L (20%)." |
| Elimination | "Pembrolizumab clearance (CV%) is approximately 23% lower [geometric mean, 195 mL/day (40%)] at steady state than that after the first dose [252 mL/day (37%)]; this decrease in clearance with time is not considered clinically important. The terminal half-life (t 1/2 ) is 22 days (32%)." |

Source: [DailyMed: Keytruda (pembrolizumab) prescribing information, Merck Sharp & Dohme LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9333c79b-d487-4538-a9f0-71b91a02b287), label version 2026-10-16; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-pembrolizumab-1 -->

## Safety Considerations

- **Drug Interactions**: 13 interaction records were found.
  - **Major**: lenalidomide, pomalidomide, thalidomide.
  - **Moderate**: systemic corticosteroids, namely hydrocortisone, triamcinolone, dexamethasone, betamethasone, budesonide, prednisolone, prednisone, methylprednisolone and deflazacort. Corticosteroids are suspected of reducing immunotherapy efficacy (a cohort study of first-line pembrolizumab in NSCLC examined this).
  - The remaining record is the PD-1 (CD279) target, which is pharmacology information rather than an interaction.

Please refer to the package insert for warnings and contraindications. The package insert warnings are currently missing, which blocks formal safety screening.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a model score. There are no trials, no publications and no mechanistic rationale for gingival fibromatosis.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (currently a blocking gap)
- Mechanism of action data from DrugBank
- Any biological evidence linking PD-1 signalling to gingival fibromatosis
- Clarification of regulatory status

<!-- review:begin nz-lic-20261106-pembrolizumab-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of regulatory status, since both New Zealand licences are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-pembrolizumab-2 -->

---

### Note on other predictions

None of the other top-ranked predictions had direct clinical support. Most are rare genetic or benign conditions with no PD-1 rationale (inclusion body myopathy with Paget disease, ovarioleukodystrophy, lung fibroma, lung hamartoma, and a rare leukomelanoderma syndrome). Two are subsets of the approved lung cancer indication (lung hilum carcinoma and pulmonary sulcus neoplasm), which would be an extension of an existing indication rather than true repurposing. The large body of lung cancer trials and literature matched to "lung benign neoplasm" and "lung germ cell tumor" concerns malignant NSCLC and SCLC and general checkpoint-inhibitor research, so it should not be credited to those indications.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Both New Zealand licences for pembrolizumab are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since both New Zealand licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Keytruda (pembrolizumab) prescribing information, Merck Sharp & Dohme LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9333c79b-d487-4538-a9f0-71b91a02b287) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Keytruda (pembrolizumab) prescribing information, Merck Sharp & Dohme LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9333c79b-d487-4538-a9f0-71b91a02b287) |
| 2026-12-24 | Registered trials for the predicted indications listed (12 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Keytruda added as a quotation | Added a sourced section | [Keytruda — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/k/Keytruda.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

