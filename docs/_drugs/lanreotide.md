---
layout: default
title: Lanreotide
parent: Model Prediction Only (L5)
nav_order: 258
evidence_level: L5
indication_count: 5
last_modified_at: 2026-11-24
monitor_inn: "LANREOTIDE"
predicted_indications: ["hypertrichosis (disease)", "malformation syndrome with odontal and/or periodontal component", "syndrome with a Dandy-Walker malformation as major feature", "isolated genetic hair shaft abnormality", "Ambras type hypertrichosis universalis congenita"]
description: "Lanreotide: predicted new indication Hypertrichosis (disease) (evidence level L5). In New Zealand: 7 Pharmac Schedule items"
---

# Lanreotide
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

## Lanreotide: Hypertrichosis (disease)
{: .text-alpha }

## One-Sentence Summary

Lanreotide is a somatostatin analogue originally used to treat acromegaly, hyperpituitarism and pituitary gigantism.
The TxGNN model predicts it may be effective for **hypertrichosis**, but **no clinical trials or publications** currently support this prediction, which is purely computational.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Hypertrichosis (disease) |
| TxGNN Prediction Score | 0.9997 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (7 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 7 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for lanreotide: "Lanreotide, the active component of SOMATULINE DEPOT is an octapeptide analog of natural somatostatin. The mechanism of action of lanreotide is believed to be similar to that of natural somatostatin." ([DailyMed: Somatuline Depot (lanreotide acetate) prescribing information, Ipsen Biopharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6e4a41fd-a753-4362-87ee-8cc56ed3660d), label version 2024-10-11; accessed 2026-11-19.) Lanreotide is known to be a somatostatin analogue that suppresses growth hormone (GH) and IGF-1 secretion, which is why it is effective in acromegaly.

The link to hypertrichosis is speculative. Excess IGF-1 signalling might theoretically influence hair follicle growth, but hypertrichosis has many causes (congenital, drug-induced, metabolic), and a somatostatin-based mechanism has not been shown to apply to any of them. The very high score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

Other top-ranked predictions show the same pattern of weak mechanistic support:

| Rank | Predicted Indication | Score | Evidence | Comment |
|------|------|------|------|------|
| 2 | Malformation syndrome with odontal and/or periodontal component | 0.9996 | None | No plausible link between SSTR2/SSTR5 agonism and dental malformation |
| 3 | Syndrome with a Dandy-Walker malformation as major feature | 0.9996 | None | Structural congenital defect, unlikely to be reversed by a postnatal somatostatin analogue |
| 4 | Isolated genetic hair shaft abnormality | 0.9996 | None | Usually caused by structural gene defects (e.g. keratin genes), not the GH/IGF-1 axis |
| 5 | Ambras type hypertrichosis universalis congenita | 0.9996 | None | Linked to 8q22 rearrangements affecting TRPS1, not a somatostatin pathway |

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

Currently no related literature available.

<!-- review:begin nz-lic-20261106-lanreotide-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All seven licences are valid, and approved indication text is not available for any of them." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-lanreotide-1 -->

<!-- review:begin nz-lic-20261106-lanreotide-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Two further cancelled licences (2659131 and 2698145) are also on record." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-lanreotide-2 -->

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2659131 | Somatuline Autogel | Lanreotide | Inj 120 mg per 0.5 ml, 0.5 ml syringe | Yes |
| 2698161 | Mytolac | Lanreotide | Inj 120 mg per 0.5 ml, 0.5 ml syringe | Yes |
| 2698145 | Mytolac | Lanreotide | Inj 60 mg per 0.5 ml, 0.5 ml syringe | Yes |
| 2709597 | Mytolac S29 | Lanreotide | Inj 60 mg per 0.5 ml, 0.5 ml syringe | Yes |
| 2720264 | Somatuline Autogel | Lanreotide | Inj 60 mg per 0.5 ml, 0.5 ml syringe | Yes |
| 2698153 | Mytolac | Lanreotide | Inj 90 mg per 0.5 ml, 0.5 ml syringe | Yes |
| 2720272 | Somatuline Autogel | Lanreotide | Inj 90 mg per 0.5 ml, 0.5 ml syringe | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-lanreotide-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for lanreotide (listed in the United States as lanreotide acetate). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Lanreotide acetate is thought to form a drug depot at the injection site due to the interaction of the formulation with physiological fluids. The most likely mechanism of drug release is a passive diffusion of the precipitated drug from the depot towards the surrounding tissues, followed by the absorption to the bloodstream. After a single, deep subcutaneous administration, the mean absolute bioavailability of lanreotide acetate in healthy subjects was 73.4%, 69%, and 78.4% for the 60 mg, 90 mg, and 120 mg doses, respectively. Mean C max values ranged from 4.3 ng/mL to 8.4 ng/mL during the first day." |

Source: [DailyMed: lanreotide acetate prescribing information, Amneal Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e240b3b9-7a07-46b5-bacc-04e915d4ebd4), label version 2026-09-23; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-lanreotide-1 -->

<!-- review:begin nz-lsmpc-20261225-lanreotide-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Somatuline Autogel, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Somatuline Autogel is indicated for:
> • the treatment of acromegaly when the circulating levels of growth hormone and IGF-1 remain abnormal after surgery and/or radiotherapy or in patients who are dopamine agonist treatment refractory
> • the treatment of symptoms of carcinoid syndrome associated with carcinoid (neuroendocrine) tumours
> • the treatment of well or moderately differentiated gastroenteropancreatic neuroendocrine tumours (GEP-NETs) in adult patients with unresectable locally advanced or metastatic disease.

Source: [Somatuline Autogel — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/SomatulineAutoGel.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2659131; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-lanreotide-1 -->

## Safety Considerations

- **Disease-level cautions from the knowledge graph** (these are drug-disease contraindication links, not package insert text): hypertension, liver disease, gallbladder disease and gallstones (cholelithiasis, cholecystolithiasis, choledocholithiasis), hyperglycaemia, hypoglycaemia, hypothyroidism (including myxedema and congenital hypothyroidism), and impaired renal function.
- **Drug Interactions**: 100 interactions were identified in total, and the 20 reviewed are all rated Moderate. They are dominated by glucose-lowering agents, which is consistent with lanreotide's effect on glucose regulation:
  - Insulins (aspart, degludec, detemir, glargine, glulisine, isophane, regular)
  - Metformin, pioglitazone, acarbose, chlorpropamide, glimepiride
  - GLP-1 receptor agonists (albiglutide, dulaglutide, semaglutide)
  - DPP-4 inhibitors (alogliptin, linagliptin)
  - SGLT2 inhibitors (canagliflozin, dapagliflozin, empagliflozin)

Package insert warnings and contraindications were not available, so please refer to the package insert for authoritative safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests solely on a TxGNN model (deep learning) score (L5), with no clinical trials, no literature and no plausible mechanism.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe (a blocking gap for safety screening)
- Mechanism of action data from DrugBank to allow a proper mechanistic analysis
- Preclinical or observational evidence linking somatostatin or GH/IGF-1 signalling to hypertrichosis

<!-- review:begin nz-lic-20261106-lanreotide-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Preclinical or observational evidence linking somatostatin or GH/IGF-1 signalling to hypertrichosis / A review of the current registration and supply situation, since all seven licences are valid" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-lanreotide-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All seven licences are valid, and approved indication text is not available for any of them" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Two further cancelled licences (2659131 and 2698145) are also on record" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "A review of the current registration and supply situation, since all seven licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Somatuline Depot (lanreotide acetate) prescribing information, Ipsen Biopharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6e4a41fd-a753-4362-87ee-8cc56ed3660d) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: lanreotide acetate prescribing information, Amneal Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=e240b3b9-7a07-46b5-bacc-04e915d4ebd4) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Somatuline Autogel added as a quotation | Added a sourced section | [Somatuline Autogel — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/s/SomatulineAutoGel.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

