---
layout: default
title: Olsalazine
parent: Model Prediction Only (L5)
nav_order: 338
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "OLSALAZINE"
predicted_indications: ["myelodysplastic syndrome", "hypotrichosis simplex of the scalp", "congenital hypotrichosis milia", "alopecia", "diffuse alopecia areata", "partial deletion of the long arm of chromosome 5", "unclassified myelodysplastic syndrome", "refractory cytopenia of childhood", "aregenerative anemia", "severe congenital hypochromic anemia with ringed sideroblasts"]
description: "Olsalazine: predicted new indication Myelodysplastic syndrome (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Olsalazine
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

## Olsalazine: Myelodysplastic syndrome
{: .text-alpha }

## One-Sentence Summary

Olsalazine is a prodrug dimer of 5-aminosalicylic acid (5-ASA) that acts mainly in the colon. The licence data compiled for this report do not record its approved indication.
The TxGNN model predicts it may be effective for **myelodysplastic syndrome**, but there are **0 clinical trials** and **0 publications** supporting this direction, so the prediction is based on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Myelodysplastic syndrome |
| TxGNN Prediction Score | 0.9991 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for olsalazine: "Upon reaching the colon, colonic bacteria convert olsalazine into 5‑aminosalicylic acid (5-ASA or mesalazine). The mechanism of action of 5-ASA (mesalamine) is not fully understood, but appears to be a topical anti-inflammatory effect on colonic epithelial cells." ([DailyMed: Dipentum (olsalazine sodium) prescribing information, Viatris Specialty LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8512d0c6-db4e-4673-b3b4-28975c18413f), label version 2026-05-15; accessed 2026-11-19.) Olsalazine is a prodrug dimer of 5-ASA that is largely confined to the colon, and systemic exposure is minimal.

Any link to myelodysplastic syndrome (for example, anti-inflammatory or NF-kB modulation by 5-ASA) is speculative. It rests solely on the TxGNN model (deep learning) score, which may reflect similarities the model learned between related diseases, not biological evidence. Olsalazine is not known to affect haematopoiesis.

The other top-ranked predictions are mostly myelodysplastic-syndrome-related terms (unclassified MDS, refractory cytopenia of childhood, partial deletion of 5q) or rare hair and anaemia disorders (hypotrichosis, alopecia, aregenerative anaemia). Their scores come from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence, and the MDS-related terms are largely redundant with one another.

## Literature Evidence

Currently no related literature available.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 588679 | Dipentum | Olsalazine | Cap 250 mg | Yes |
| 2641704 | Atnahs Olsalazine | Olsalazine | Tab 500 mg | Yes |
| 426342 | Dipentum | Olsalazine | Tab 500 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-olsalazine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for olsalazine (listed in the United States as olsalazine sodium). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Based on oral and intravenous dosing studies, approximately 2.4% of a single 1 g oral dose is absorbed. Following oral administration of olsalazine, the 98 to 99% of a dose will reach the colon, where each molecule is rapidly converted into two molecules of 5‑ aminosalicylic acid (5-ASA) by colonic bacteria and the low prevailing redox potential found in this environment." |
| Distribution | "Olsalazine is more than 99% bound to plasma proteins. It does not interfere with protein binding of warfarin." |
| Metabolism | "The conversion of olsalazine to mesalamine (5-ASA) in the colon is similar to that of sulfasalazine, which is converted into sulfapyridine and mesalamine. Approximately 0.1% of an oral dose of olsalazine is metabolized in the liver to olsalazine-S." |
| Excretion | "Olsalazine has a very short serum half-life, approximately 0.9 hour. The urinary recovery of olsalazine is below 1%." |

Source: [DailyMed: Dipentum (olsalazine sodium) prescribing information, Viatris Specialty LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8512d0c6-db4e-4673-b3b4-28975c18413f), label version 2026-10-15; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-olsalazine-1 -->

## Safety Considerations

- **Drug Interactions**: A screening query returned 100 potential interactions. Examples of the **Major**-level interactions are:
  - Human immunoglobulin G (intravenous)
  - Human botulinum neurotoxin A/B immune globulin
  - Cidofovir
  - Iothalamic acid

  **Moderate**-level interactions include:
  - NSAIDs: ketorolac, ibuprofen, celecoxib, diclofenac
  - Nephrotoxic or potentially nephrotoxic agents: acyclovir, amphotericin B, amikacin, bacitracin, capreomycin, cisplatin, colistimethate
  - Others: azathioprine, ibandronate, chlorpropamide, clofarabine

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a TxGNN model (deep learning) score, with no clinical trials, no literature and no mechanistic data.

<!-- review:begin nz-lic-20261106-olsalazine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The prediction is supported only by a TxGNN model (deep learning) score, with no clinical trials, no literature and no mechanistic data. Olsalazine has minimal systemic absorption, and it is marketed in New Zealand, with 3 valid licences out of 3." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-olsalazine-1 -->

**To proceed, the following is needed:**
- Mechanism of action data (for example from DrugBank)
- Package insert warnings and contraindications from Medsafe, to allow safety screening
- Preclinical or mechanistic evidence for a link between 5-ASA and myelodysplastic syndrome

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Olsalazine has minimal systemic absorption, and it is marketed in New Zealand, with 3 valid licences out of 3" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Dipentum (olsalazine sodium) prescribing information, Viatris Specialty LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8512d0c6-db4e-4673-b3b4-28975c18413f) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Dipentum (olsalazine sodium) prescribing information, Viatris Specialty LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8512d0c6-db4e-4673-b3b4-28975c18413f) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

