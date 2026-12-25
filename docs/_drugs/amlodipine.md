---
layout: default
title: Amlodipine
parent: Model Prediction Only (L5)
nav_order: 35
evidence_level: L5
indication_count: 9
monitor_inn: "AMLODIPINE"
predicted_indications: ["brain stem infarction", "pulmonary hypertension with unclear multifactorial mechanism", "pulmonary hypertension owing to lung disease and/or hypoxia", "malignant hypertensive renal disease", "cerebral artery occlusion", "Braddock syndrome", "MRI defined brain infarct", "ABri amyloidosis", "intracerebral hemorrhage"]
last_modified_at: 2026-11-19
description: "Amlodipine: predicted new indication brain stem infarction (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Amlodipine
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

## Amlodipine: Calcium channel blocker → brain stem infarction
{: .text-alpha }

## One-Sentence Summary

Amlodipine is a calcium channel blocker that lowers blood pressure by relaxing blood vessels. The TxGNN model predicts it may be useful for **brain stem infarction**, with a score of 0.9994. At present **no clinical trials and no publications** specifically address this disease, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | brain stem infarction |
| TxGNN Prediction Score | 0.9994 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for amlodipine: "Amlodipine is a dihydropyridine calcium antagonist (calcium ion antagonist or slow-channel blocker) that inhibits the transmembrane influx of calcium ions into vascular smooth muscle and cardiac muscle. Experimental data suggest that amlodipine binds to both dihydropyridine and nondihydropyridine binding sites." ([DailyMed: Amlodipine Besylate 2.5 Mg (amlodipine besylate) prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1080fcea-a5da-499d-a855-690c13559071), label version 2026-07-17; accessed 2026-11-19.) Based on general pharmacology, amlodipine blocks L-type calcium channels in vascular smooth muscle, which relaxes arteries and lowers blood pressure.

Brain stem infarction is a type of ischaemic stroke, and high blood pressure is a major risk factor for stroke. Blood-pressure control could therefore be relevant to this condition. Amlodipine is also related to other stroke and cerebral infarction conditions in the model's data, so brain stem infarction appears to be a more specific subtype of an area that already overlaps with the drug's known uses, rather than a truly new therapeutic area. This is a mechanistic inference only; no study of amlodipine in brain stem infarction was supplied.

## Clinical Trial Evidence

Currently no related clinical trials registered for this disease.

## Literature Evidence

Currently no related literature available for this disease.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2592525 | Vasorex | Amlodipine | Tab 10 mg | Yes |
| 2592509 | Vasorex | Amlodipine | Tab 2.5 mg | Yes |
| 2592517 | Vasorex | Amlodipine | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-amlodipine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for amlodipine (listed in the United States as amlodipine besylate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "After oral administration of therapeutic doses of amlodipine besylate, absorption produces peak plasma concentrations between 6 and 12 hours. Absolute bioavailability has been estimated to be between 64% and 90%. The bioavailability of amlodipine besylate is not altered by the presence of food. Amlodipine besylate is extensively (about 90%) converted to inactive metabolites via hepatic metabolism with 10% of the parent compound and 60% of the metabolites excreted in the urine." |

Source: [DailyMed: amlodipine besylate prescribing information, Aphena Pharma Solutions - Tennessee, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4a2bba2d-9b7a-f43a-e063-6294a90af80e), label version 2026-02-06; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-amlodipine-1 -->

<!-- review:begin nz-lsmpc-20261225-amlodipine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Vasorex, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Vasorex is indicated for the first line treatment of hypertension and can be used as the sole agent to control blood pressure in the majority of patients. Patients not adequately controlled on a single antihypertensive agent may benefit from the addition of amlodipine, which has been used in combination with a thiazide diuretic, beta adrenoceptor blocking agent, or an angiotensin-converting enzyme inhibitor.

Source: [Vasorex — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/vasorextab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2592509; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-amlodipine-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were recorded in total. The ones listed are all of moderate severity, and include:
  - Corticosteroids: hydrocortisone, betamethasone, budesonide, dexamethasone
  - Calcium salts: calcium acetate, carbonate, chloride, citrate, gluconate, lactate and others
  - Others: aprepitant, acetylsalicylic acid, bupropion, canagliflozin, dapagliflozin, clarithromycin, clotrimazole

Please refer to the package insert for warnings and contraindications, as these were not available in the data compiled for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high (0.9994), but there are no clinical trials or publications for brain stem infarction, so the evidence level is L5 and the prediction remains unverified.

**To proceed, the following is needed:**
- Studies or trials of amlodipine specifically in brain stem infarction or posterior-circulation stroke
- Mechanism of action data
- Package insert warnings and contraindications from Medsafe
- A review of whether any benefit would go beyond ordinary blood-pressure control

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Amlodipine Besylate 2.5 Mg (amlodipine besylate) prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1080fcea-a5da-499d-a855-690c13559071) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: amlodipine besylate prescribing information, Aphena Pharma Solutions - Tennessee, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4a2bba2d-9b7a-f43a-e063-6294a90af80e) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Vasorex added as a quotation | Added a sourced section | [Vasorex — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/v/vasorextab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

