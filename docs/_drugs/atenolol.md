---
layout: default
title: Atenolol
parent: Model Prediction Only (L5)
nav_order: 48
evidence_level: L5
indication_count: 5
monitor_inn: "ATENOLOL"
predicted_indications: ["malignant hypertensive renal disease", "pulmonary hypertension with unclear multifactorial mechanism", "pulmonary hypertension owing to lung disease and/or hypoxia", "Braddock syndrome", "chronic pulmonary heart disease"]
last_modified_at: 2026-12-01
description: "Atenolol: predicted new indication Malignant hypertensive renal disease (evidence level L5). Approved use: Hypertension and myocardial infarction"
---

# Atenolol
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

## Atenolol: From Hypertension to Malignant Hypertensive Renal Disease
{: .text-alpha }

## One-Sentence Summary

Atenolol is a beta-1 selective blocker whose recorded uses in the knowledge graph include hypertension and myocardial infarction.
The TxGNN model predicts it may be useful for **malignant hypertensive renal disease**, but this rests on a model prediction only, with **0 clinical trials** and **0 publications** directly studying this disease.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Hypertension and myocardial infarction (relations recorded in the knowledge graph; no approved indication text is available in the New Zealand licence records) |
| Predicted New Indication | Malignant hypertensive renal disease |
| TxGNN Prediction Score | 0.9985 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Number of Approvals | 3 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for atenolol: "TENORMIN is a beta 1 -selective (cardioselective) beta-adrenergic receptor blocking agent without membrane stabilizing or intrinsic sympathomimetic (partial agonist) activities. This preferential effect is not absolute, however, and at higher doses, TENORMIN inhibits beta 2 -adrenoreceptors, chiefly located in the bronchial and vascular musculature." ([DailyMed: Tenormin (atenolol) prescribing information, Upsher-Smith Laboratories, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6e850b1e-28a4-4ff8-8ed7-bb0b29faa28a), label version 2025-09-18; accessed 2026-11-19.) Based on general pharmacology, atenolol is a beta-1 selective blocker that lowers blood pressure and reduces renin release. This gives a plausible link to hypertension-related kidney injury.

Malignant hypertensive renal disease is a severe consequence of uncontrolled hypertension. The high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

The prediction should be treated cautiously. Malignant hypertension is usually managed with rapidly titratable intravenous agents rather than oral atenolol. No trials or publications were found for this disease, so the score is a hypothesis only.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available for malignant hypertensive renal disease.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2403366 | Atenolol AFT | Atenolol | Oral liq 25 mg per 5 ml | Yes |
| 2627159 | Atenolol Viatris | Atenolol | Tab 100 mg | Yes |
| 2627140 | Viatris | Atenolol | Tab 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-atenolol-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for atenolol. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "and Metabolism In man, absorption of an oral dose is rapid and consistent but incomplete. Approximately 50% of an oral dose is absorbed from the gastrointestinal tract, the remainder being excreted unchanged in the feces. Peak blood levels are reached between two and four hours after ingestion. Unlike propranolol or metoprolol, but like nadolol, atenolol tablets undergo little or no metabolism by the liver, and the absorbed portion is eliminated primarily by renal excretion." |

Source: [DailyMed: atenolol prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e115f27a-6a7c-498c-b4a1-2d4c5716af22), label version 2020-10-01; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-atenolol-1 -->

<!-- review:begin nz-lsmpc-20261225-atenolol-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Atenolol-AFT, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> • Management of hypertension.
> • Management of angina pectoris.

Source: [Atenolol-AFT — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/atenololaftsol.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2403366; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-atenolol-1 -->

## Safety Considerations

- **Relations recorded in the knowledge graph (not label text)**: Atenolol is linked to contraindication relations with several conditions, including:
  - Respiratory and allergic: asthma (intrinsic and allergic), anaphylaxis
  - Cardiovascular: atrioventricular block, Raynaud disease
  - Metabolic and endocrine: type 1 and type 2 diabetes mellitus, diabetic ketoacidosis, gout, hypercalcemia, potassium deficiency
  - Other: liver failure, pancreatitis, anuria, systemic lupus erythematosus, psoriasis, anxiety and related disorders
- **Drug Interactions**: 100 interactions were identified in the data compiled for this report. The first 20 listed are mostly Moderate, for example epinephrine, hydrocortisone and other corticosteroids, bupropion, morphine, atropine, hyoscyamine, acetohexamide, and calcium salts. Minor ones include acetylsalicylic acid, aluminum hydroxide and attapulgite.

Package insert warnings and contraindications have not been retrieved, so please refer to the package insert for authoritative safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a model score, with no clinical trials or publications on this disease (Evidence Level L5). Malignant hypertension is normally treated with intravenous agents, and package insert safety data have not yet been reviewed.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from the Medsafe data sheet
- Mechanism of action data
- Clinical or observational studies directly examining atenolol in malignant hypertensive renal disease
- A comparison with standard treatment for malignant hypertension to establish whether oral atenolol has a role

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Tenormin (atenolol) prescribing information, Upsher-Smith Laboratories, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6e850b1e-28a4-4ff8-8ed7-bb0b29faa28a) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: atenolol prescribing information, Proficient Rx LP](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e115f27a-6a7c-498c-b4a1-2d4c5716af22) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Atenolol-AFT added as a quotation | Added a sourced section | [Atenolol-AFT — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/atenololaftsol.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

