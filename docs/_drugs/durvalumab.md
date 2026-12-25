---
layout: default
title: Durvalumab
parent: Model Prediction Only (L5)
nav_order: 170
evidence_level: L5
indication_count: 6
monitor_inn: "DURVALUMAB"
predicted_indications: ["uterine ligament adenocarcinoma", "endocervical carcinoma", "adenoid cystic carcinoma of the cervix uteri", "uterine ligament serous adenocarcinoma", "signet ring cell variant cervical mucinous adenocarcinoma", "intestinal variant cervical mucinous adenocarcinoma"]
last_modified_at: 2026-11-24
description: "Durvalumab: predicted new indication uterine ligament adenocarcinoma (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Durvalumab
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **6** 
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

## Durvalumab: anti-PD-L1 immune checkpoint inhibitor → uterine ligament adenocarcinoma
{: .text-alpha }

## One-Sentence Summary

Durvalumab is an anti-PD-L1 monoclonal antibody that is marketed in New Zealand.
The TxGNN model predicts it may be effective for **uterine ligament adenocarcinoma**, with a score of **0.9992**.
There are currently **no clinical trials and no publications** that directly study this disease, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | uterine ligament adenocarcinoma |
| TxGNN Prediction Score | 0.9992 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for durvalumab: "Expression of programmed cell death ligand-1 (PD-L1) can be induced by inflammatory signals (e.g., IFN-gamma) and can be expressed on both tumor cells and tumor-associated immune cells in the tumor microenvironment. PD-L1 blocks T-cell function and activation through interaction with PD-1 and CD80 (B7.1). […] Durvalumab is a human immunoglobulin G1 kappa (IgG1κ) monoclonal antibody that binds to PD-L1 and blocks the interaction of PD-L1 with PD-1 and CD80 (B7.1)." ([DailyMed: Imfinzi (durvalumab) prescribing information, AstraZeneca Pharmaceuticals LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8baba4ea-2855-42fa-9bd9-5a7548d4cec3), label version 2026-08-31; accessed 2026-11-19.) Durvalumab is known as an antibody that blocks PD-L1, a checkpoint protein that tumours use to evade immune attack. Blocking it can restore T-cell activity against cancer cells.

A plausible rationale is that PD-L1 blockade could work in gynaecological adenocarcinomas, since some of these tumours express PD-L1. However, none of the data compiled for this report supports this for uterine ligament adenocarcinoma specifically. The prediction is a model output and should be treated as a hypothesis only.

## Clinical Trial Evidence

Currently no related clinical trials registered for uterine ligament adenocarcinoma.

For context only, a completed Phase 1 trial (n=20) tested durvalumab plus tremelimumab with hypofractionated radiotherapy in recurrent or metastatic cervical, vaginal or vulvar cancer ([NCT03452332](https://clinicaltrials.gov/study/NCT03452332)). It addresses a different disease and does not count as evidence for this prediction.

<!-- review:begin nz-ct-20261224-durvalumab-1 -->

## Registered Trials for the Predicted Indications

The table lists registered clinical trials that name durvalumab and that were found for the predicted indications shown on this page. The entries are reproduced from the registry record (ClinicalTrials.gov); registration is not evidence that the drug works for the indication, and nothing in this table changes the evidence level or the recommendation on this page.

| Predicted indication | Trial | Phase | Status | Enrolment | Start | Completion |
|------|------|------|------|------|------|------|
| endocervical carcinoma | [NCT03452332](https://clinicaltrials.gov/study/NCT03452332) | Phase 1 | Completed | 20 | 2018-07-18 | 2023-08-11 |

Source: trial registry records collected for this report (ClinicalTrials.gov); 1 record matched the predicted indications on this page. Checked 2026-12-24.

<!-- review:end nz-ct-20261224-durvalumab-1 -->

## Literature Evidence

Currently no related literature available.

<!-- review:begin nz-lic-20261106-durvalumab-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All three licences are valid." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-durvalumab-1 -->

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2642166 | Baxter | Durvalumab | Inj 1 mg for ECP | Yes |
| 2578433 | Imfinzi | Durvalumab | Inj 50 mg per ml, 10 ml vial | Yes |
| 2578425 | Imfinzi | Durvalumab | Inj 50 mg per ml, 2.4 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-durvalumab-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for durvalumab. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "The geometric mean (% coefficient of variation [CV%]) steady state volume of distribution (Vss) was 5.4 (13.1%) L." |
| Elimination | "Durvalumab clearance decreases over time, with a mean maximal reduction (CV%) from baseline values of approximately 23% (57%) resulting in a geometric mean (CV%) steady state clearance (CLss) of 8 mL/h (39%) at day 365; the decrease in CLss is not considered clinically relevant. The geometric mean (CV%) terminal half-life, based on baseline CL was approximately 21 (26%) days." |

Source: [DailyMed: Imfinzi (durvalumab) prescribing information, AstraZeneca Pharmaceuticals LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8baba4ea-2855-42fa-9bd9-5a7548d4cec3), label version 2026-11-13; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-durvalumab-1 -->

<!-- review:begin nz-lsmpc-20261225-durvalumab-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Imfinzi, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Urothelial carcinoma
> IMFINZI is indicated for the treatment of adult patients with locally advanced or metastatic urothelial carcinoma who:
> • have disease progression during or following platinum-containing chemotherapy.
> • have disease progression within 12 months of neoadjuvant or adjuvant treatment with platinum-containing chemotherapy.

Source: [Imfinzi — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/i/imfinziinf.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2578425; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-durvalumab-1 -->

## Safety Considerations

- **Drug Interactions**: 81 interactions were identified. Examples include:
  - **Major**: adalimumab.
  - **Moderate**: systemic corticosteroids (hydrocortisone, dexamethasone, prednisone, methylprednisolone and others), roflumilast, alemtuzumab, anakinra, and some vaccines. Corticosteroids and other immunosuppressants may reduce the effect of an immune checkpoint inhibitor.
  - **Minor**: zinc salts.

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high, but there are no trials or publications for uterine ligament adenocarcinoma, so the evidence level is L5. The mechanistic rationale is speculative.

**To proceed, the following is needed:**
- Studies or case series of PD-L1 blockade in this tumour type, or a close histological group
- Mechanism of action data and PD-L1 expression data for this tumour
- Package insert warnings and contraindications from Medsafe
- A review of how corticosteroid and immunosuppressant co-medication would be managed

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All three licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Imfinzi (durvalumab) prescribing information, AstraZeneca Pharmaceuticals LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8baba4ea-2855-42fa-9bd9-5a7548d4cec3) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Imfinzi (durvalumab) prescribing information, AstraZeneca Pharmaceuticals LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8baba4ea-2855-42fa-9bd9-5a7548d4cec3) |
| 2026-12-24 | Registered trials for the predicted indications listed (1 record), quoted from the trial registry entries | Added a sourced section | [ClinicalTrials.gov](https://clinicaltrials.gov/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Imfinzi added as a quotation | Added a sourced section | [Imfinzi — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/i/imfinziinf.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

