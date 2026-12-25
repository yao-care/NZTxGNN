---
layout: default
title: Ocrelizumab
parent: Model Prediction Only (L5)
nav_order: 332
evidence_level: L5
indication_count: 5
last_modified_at: 2026-11-24
monitor_inn: "OCRELIZUMAB"
predicted_indications: ["HER2 positive breast carcinoma", "normal breast-like subtype of breast carcinoma", "progesterone-receptor positive breast cancer", "breast tumor luminal A or B", "progesterone-receptor negative breast cancer"]
description: "Ocrelizumab: predicted new indication HER2 positive breast carcinoma (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Ocrelizumab
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **5** 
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

## Ocrelizumab: HER2 positive breast carcinoma
{: .text-alpha }

## One-Sentence Summary

Ocrelizumab is an anti-CD20 antibody originally used to treat progressive multiple sclerosis.
The TxGNN model predicts it may be effective for **HER2-positive breast carcinoma**,
but there are currently **0 clinical trials** and **0 publications** supporting this specific prediction, so it rests on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | HER2 positive breast carcinoma |
| TxGNN Prediction Score | 0.9989 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for ocrelizumab: "The precise mechanism by which ocrelizumab exerts its therapeutic effects in multiple sclerosis is unknown, but is presumed to involve binding to CD20, a cell surface antigen present on pre-B and mature B lymphocytes. Following cell surface binding to B lymphocytes, ocrelizumab results in antibody-dependent cellular cytolysis and complement-mediated lysis." ([DailyMed: Ocrevus (ocrelizumab) prescribing information, Genentech, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9da42362-3bb5-4b83-b4bb-b59fd4e55f0d), label version 2026-05-14; accessed 2026-11-19.) Based on known information, ocrelizumab is a humanized anti-CD20 monoclonal antibody that depletes B cells. Its efficacy in multiple sclerosis has been demonstrated, but the data compiled for this report do not show a mechanistic link to HER2-positive breast carcinoma.

The original indication (an autoimmune neurological disease) and the predicted indication (a breast cancer subtype) are biologically quite distant. The compiled data give no evidence that CD20-directed B-cell depletion is relevant to HER2-driven tumours. The high TxGNN score (0.9989) is a computational signal only and should be treated as a hypothesis, not as evidence of efficacy.

The same applies to the other breast cancer subtypes predicted for this drug (normal breast-like subtype, progesterone-receptor positive, luminal A or B, and progesterone-receptor negative; scores 99.80–0.9981). None has clinical trials, and the only literature returned (for luminal A/B) concerns multiple sclerosis and other immune conditions, not breast cancer.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for HER2-positive breast carcinoma.

For the lower-ranked prediction "breast tumor luminal A or B", 18 publications were retrieved, but the ones reviewed concern ocrelizumab or B-cell therapy in multiple sclerosis, lupus, or hypogammaglobulinemia. They appear to be matches on the drug name rather than breast cancer evidence, so they are not counted as support for this prediction.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2540789 | Ocrevus | Ocrelizumab | Inj 30 mg per ml, 10 ml vial | Yes |
| 2717441 | Ocrevus SC | Ocrelizumab | Inj 40 mg per ml, 23 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-ocrelizumab-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for ocrelizumab. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Distribution | "The population PK estimate of the central volume of distribution was 2.78 L. Peripheral volume and inter-compartment clearance were estimated at 2.68 L and 0.29 L/day, respectively." |
| Elimination | "Constant clearance was estimated at 0.17 L/day, and initial time-dependent clearance at 0.05 L/day, which declined with a half-life of 33 weeks. The terminal elimination half-life was 26 days." |
| Metabolism | "The metabolism of OCREVUS has not been directly studied because antibodies are cleared principally by catabolism." |

Source: [DailyMed: Ocrevus (ocrelizumab) prescribing information, Genentech, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9da42362-3bb5-4b83-b4bb-b59fd4e55f0d), label version 2026-11-13; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-ocrelizumab-1 -->

<!-- review:begin nz-lsmpc-20261225-ocrelizumab-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Ocrevus, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Ocrevus is indicated for the treatment of adult patients with relapsing forms of multiple sclerosis (RMS) to suppress relapses and disease progression (clinical and subclinical disease activity).
> Ocrevus is indicated for the treatment of adult patients with primary progressive multiple sclerosis (PPMS) to delay disease progression and reduce deterioration in walking speed.

Source: [Ocrevus — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/o/Ocrevusinf.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2540789; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-ocrelizumab-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were identified in the interaction screening. Examples:
  - Moderate: corticosteroids (hydrocortisone, prednisolone, prednisone, dexamethasone, betamethasone, budesonide, triamcinolone), radiopharmaceuticals (iobenguane I-131, ibritumomab tiuxetan, tositumomab, samarium-153 lexidronam), albendazole, pentamidine, levamisole
  - Minor: zinc salts (sulfate, acetate, gluconate, chloride)

For other safety information (warnings and contraindications), please refer to the package insert.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by the TxGNN model score (L5), with no clinical trials or relevant publications, and no mechanistic link between CD20 B-cell depletion and HER2-positive breast carcinoma is established.

<!-- review:begin nz-lic-20261106-ocrelizumab-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The prediction is supported only by the TxGNN model score (L5), with no clinical trials or relevant publications, and no mechanistic link between CD20 B-cell depletion and HER2-positive breast carcinoma is established. In addition, both New Zealand licences for the drug are cancelled." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ocrelizumab-1 -->

**To proceed, the following is needed:**
- Mechanism of action data and a biologically plausible rationale linking CD20 B-cell depletion to HER2-positive breast cancer
- Preclinical or other supporting studies in breast cancer models
- Package insert warnings and contraindications (a blocking gap for safety screening)
- Clarification of the New Zealand regulatory status
- Assessment of route and formulation compatibility for an oncology setting

<!-- review:begin nz-lic-20261106-ocrelizumab-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the New Zealand regulatory status, since both licences are cancelled" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ocrelizumab-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "In addition, both New Zealand licences for the drug are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since both licences are cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Ocrevus (ocrelizumab) prescribing information, Genentech, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9da42362-3bb5-4b83-b4bb-b59fd4e55f0d) |
| 2026-12-24 | Pharmacokinetics section added (Distribution, Elimination, Metabolism), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Ocrevus (ocrelizumab) prescribing information, Genentech, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=9da42362-3bb5-4b83-b4bb-b59fd4e55f0d) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Ocrevus added as a quotation | Added a sourced section | [Ocrevus — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/o/Ocrevusinf.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

