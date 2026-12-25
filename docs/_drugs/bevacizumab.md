---
layout: default
title: Bevacizumab
parent: Model Prediction Only (L5)
nav_order: 64
evidence_level: L5
indication_count: 10
monitor_inn: "BEVACIZUMAB"
predicted_indications: ["epiglottis neoplasm", "benign neoplasm of tongue", "tumor of testis and paratestis", "benign neoplasm of hypopharynx", "benign neoplasm of floor of mouth", "cervical neuroblastoma", "cystic neoplasm", "nasal cavity inverting papilloma", "mesenchymoma", "schwannoma of jugular foramen"]
last_modified_at: 2026-11-19
description: "Bevacizumab: predicted new indication epiglottis neoplasm (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Bevacizumab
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

## Bevacizumab: anti-VEGF-A monoclonal antibody → epiglottis neoplasm
{: .text-alpha }

## One-Sentence Summary

Bevacizumab is a monoclonal antibody that blocks VEGF-A, a driver of tumour blood-vessel growth, and is used in oncology.
The TxGNN model predicts it may be relevant to **epiglottis neoplasm**, but **no clinical trials and no publications** directly support this prediction in the data compiled for this report.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | epiglottis neoplasm |
| TxGNN Prediction Score | 0.9990 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for bevacizumab: "Bevacizumab products bind VEGF and prevent the interaction of VEGF to its receptors (Flt-1 and KDR) on the surface of endothelial cells. The interaction of VEGF with its receptors leads to endothelial cell proliferation and new blood vessel formation in in vitro models of angiogenesis." ([DailyMed: Vegzelma (bevacizumab-adcd) prescribing information, CELLTRION USA, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4cdcccda-7b9a-49d0-ac50-f4605a3c0ebe), label version 2026-08-21; accessed 2026-11-19.) Based on general knowledge, bevacizumab binds VEGF-A and so reduces the formation of new blood vessels that tumours depend on for growth.

Head and neck tumours, including those arising in the epiglottis, can be vascular and may depend on VEGF signalling. This offers a plausible mechanistic link. However, it is only a computational prediction: no study provided here has tested bevacizumab in epiglottis neoplasm, and similarity to the existing uses has not been assessed.

## Clinical Trial Evidence

Currently no related clinical trials registered for this predicted indication.

<!-- review:begin nz-ct-20261224-bevacizumab-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name bevacizumab and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| cervical neuroblastoma | [NCT00101348](https://clinicaltrials.gov/study/NCT00101348) | Phase 1/2 | Completed | 66 | 2005-01 | 2008-05 |
| cervical neuroblastoma | [NCT00492089](https://clinicaltrials.gov/study/NCT00492089) | Phase 2 | Completed | 11 | 2007-06 | 2010-08 |
| cervical neuroblastoma | [NCT00023959](https://clinicaltrials.gov/study/NCT00023959) | Phase 1 | Completed | 39 | 2001-07 | – |
| cystic neoplasm | [NCT00565851](https://clinicaltrials.gov/study/NCT00565851) | Phase 3 | Active Not Recruiting | 1052 | 2007-12-06 | 2028-01-01 |
| cystic neoplasm | [NCT03074513](https://clinicaltrials.gov/study/NCT03074513) | Phase 2 | Active Not Recruiting | 133 | 2017-03-03 | 2027-09-30 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 5 records matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-bevacizumab-1 -->

## Literature Evidence

Currently no related literature available for this predicted indication.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2700468 | Baxter | Bevacizumab | Inj 1 mg for ECP | Yes |
| 2700719 | Vegzelma | Bevacizumab | Inj 25 mg per ml, 16 ml vial | Yes |
| 2700700 | Vegzelma | Bevacizumab | Inj 25 mg per ml, 4 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-bevacizumab-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Vegzelma, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Metastatic Colorectal Cancer
> Vegzelma (bevacizumab) in combination with fluoropyrimidine-based chemotherapy is indicated for the treatment of patients with metastatic colorectal cancer.

Source: [Vegzelma — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/Vegzelmainf.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2700700; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-bevacizumab-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Targeted therapy (anti-VEGF monoclonal antibody) |
| Myelosuppression Risk | Please refer to the package insert warnings and precautions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Please refer to the package insert warnings and precautions |
| Handling Protection | Please refer to the package insert warnings and precautions |

<!-- review:begin nz-pk-20261224-bevacizumab-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for bevacizumab (listed in the United States as bevacizumab-adcd). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "The mean (% coefficient of variation [CV%]) central volume of distribution is 2.9 (22%) L." |
| Elimination | "The mean (CV%) clearance is 0.23 L/day. The estimated half-life is 20 days (11 to 50 days)." |

Source: [DailyMed: Vegzelma (bevacizumab-adcd) prescribing information, CELLTRION USA, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4cdcccda-7b9a-49d0-ac50-f4605a3c0ebe), label version 2026-08-21; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-bevacizumab-1 -->

## Safety Considerations

- **Drug Interactions**: 22 interactions were recorded in the data compiled for this report. Those rated **Major** are:
  - Deferiprone
  - Samarium (153Sm) lexidronam
  - Panitumumab
  - Sunitinib
  - Thalidomide

  The remaining interactions are rated Moderate. They include bisphosphonates (alendronic, risedronic, etidronic, pamidronic and tiludronic acids, ibandronate), growth-factor agents (filgrastim, pegfilgrastim, sargramostim, palifermin), idelalisib, romosozumab, and several radiopharmaceuticals (strontium-89, radium-223, phosphorus-32).

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is very high (0.9990), but no trial or publication studies bevacizumab in epiglottis neoplasm, so the evidence level is L5. The link rests only on the general role of VEGF in tumour angiogenesis.

**To proceed, the following is needed:**
- Package insert warnings and contraindications (not yet available)
- Detailed mechanism-of-action data
- Clinical or preclinical studies specific to epiglottis or laryngeal neoplasms
- A review of the Major drug interactions in the intended treatment setting
- Confirmation of the current licence situation in New Zealand

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism-of-action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Vegzelma (bevacizumab-adcd) prescribing information, CELLTRION USA, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4cdcccda-7b9a-49d0-ac50-f4605a3c0ebe) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Vegzelma (bevacizumab-adcd) prescribing information, CELLTRION USA, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4cdcccda-7b9a-49d0-ac50-f4605a3c0ebe) |
| 2026-12-24 | Registered trials for the predicted indications listed (5 records), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Vegzelma added as a quotation | Added a sourced section | [Vegzelma — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/Vegzelmainf.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

