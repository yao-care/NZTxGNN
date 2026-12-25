---
layout: default
title: Nitisinone
parent: Model Prediction Only (L5)
nav_order: 324
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "NITISINONE"
predicted_indications: ["renal tubular acidosis", "galactosemia", "serpinopathy with toxic serpin polymerization", "C1 inhibitor deficiency", "glycogen storage disease", "adult polyglucosan body disease", "glycogen storage disease due to glucose-6-phosphatase deficiency", "Griscelli syndrome", "granulomatous disease, chronic, X-linked", "ermine phenotype"]
description: "Nitisinone: predicted new indication Renal tubular acidosis (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Nitisinone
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

## Nitisinone: Renal tubular acidosis
{: .text-alpha }

## One-Sentence Summary

Nitisinone is an HPPD inhibitor originally used to treat hereditary tyrosinemia.
The TxGNN model predicts it may be effective for **renal tubular acidosis**, but **no clinical trials** and **no relevant publications** currently support this direction.
The prediction is a computational signal only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Renal tubular acidosis |
| TxGNN Prediction Score | 0.9996 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for nitisinone: "Nitisinone is a competitive inhibitor of 4-hydroxyphenyl-pyruvate dioxygenase, an enzyme upstream of fumarylacetoacetate hydrolase (FAH) in the tyrosine catabolic pathway. By inhibiting the normal catabolism of tyrosine in patients with HT-1, nitisinone prevents the accumulation of the catabolic intermediates maleylacetoacetate and fumarylacetoacetate." ([DailyMed: Nityr (nitisinone) prescribing information, Cycle Pharmaceuticals Ltd.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=00fd1905-27e4-420e-8dc5-a69e4ddc1526), label version 2026-10-21; accessed 2026-11-19.) From general knowledge, nitisinone inhibits 4-hydroxyphenylpyruvate dioxygenase (HPPD), an enzyme in tyrosine breakdown. Blocking it prevents the build-up of toxic downstream metabolites such as succinylacetone in hereditary tyrosinemia type 1.

Renal tubular dysfunction (a Fanconi-type picture) is a feature of hereditary tyrosinemia type 1. This is probably why the model links the two conditions. However, that kidney involvement is caused by the toxic metabolites and is already covered by the original indication. No separate mechanistic rationale has been established for other forms of renal tubular acidosis, so the high score (0.9996) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence of therapeutic benefit.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for renal tubular acidosis.

For context, the second-ranked prediction (galactosemia) returned three narrative reviews on pediatric liver disease and inborn errors of metabolism. They discuss tyrosinemia and galactosemia as differential diagnoses and do not show benefit from nitisinone in galactosemia.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2677709 | Nitisinone LogixX Pharma | Nitisinone | Cap 10 mg | Yes |
| 2677687 | Nitisinone LogixX Pharma | Nitisinone | Cap 2 mg | Yes |
| 2677695 | Nitisinone LogixX Pharma | Nitisinone | Cap 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-nitisinone-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for nitisinone. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "The pharmacokinetic characteristics following single oral administration of ORFADIN 30 mg under fasting conditions are shown in Table 3. Compared to ORFADIN capsule, the median T max occurred about 3 hours earlier with ORFADIN oral suspension." |
| Distribution | "In vitro binding of nitisinone to human plasma proteins is greater than 95% at 50 micromolar concentration." |
| Elimination | "The mean terminal plasma half-life of single dose nitisinone in healthy male subjects is 54 hours. The mean (CV%)apparent plasma clearance in 18 healthy adults following multiple once daily doses of ORFADIN 80 mg is 113 mL/h." |
| Metabolism | "In vitro studies have shown that nitisinone is relatively stable in human liver microsomes with minor metabolism possibly mediated by CYP3A4 enzyme." |
| Excretion | "Renal elimination of nitisinone is of minor importance, since the mean of the fraction of dose excreted as unchanged nitisinone in the urine (fe(%)) was 3.0% (n=3) following multiple oral doses of 80 mg daily in healthy subjects. The estimated mean (CV%) renal clearance of nitisinone was 0.003 L/h (25%)." |

Source: [DailyMed: Orfadin (nitisinone) prescribing information, Swedish Orphan Biovitrum AB (publ)](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=00307f42-748d-4227-8c6f-ed5f0a89ae0a), label version 2025-12-18; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-nitisinone-1 -->

<!-- review:begin nz-lsmpc-20261225-nitisinone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Nitisinone (LogixX Pharma), as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Treatment of adult and paediatric (in any age range) patients with confirmed diagnosis of hereditary tyrosinemia type 1 (HT-1) in combination with dietary restriction of tyrosine and phenylalanine.

Source: [Nitisinone (LogixX Pharma) — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/NitisinoneDiPharmacap.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2677687; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-nitisinone-1 -->

## Safety Considerations

- **Disease-level cautions (knowledge graph, not label text)**: the graph links nitisinone to kidney disease, pyoureter, thrombocytopenia, leukopenia and hypophosphatemia as contraindication or caution signals. Kidney disease is particularly relevant to a renal indication and needs clarification.
- **Drug Interactions**: 100 interactions were found, mostly of Moderate severity. Examples include abiraterone, amiodarone, amlodipine, nifedipine, ibuprofen, dexamethasone, pioglitazone, isotretinoin, atazanavir, aprepitant, apalutamide, baricitinib and bicalutamide. Armodafinil is rated Minor.

Please refer to the package insert for full warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a model score alone. There are no clinical trials or supporting publications, and no independent mechanistic basis beyond the kidney involvement already seen in tyrosinemia.

**To proceed, the following is needed:**
- Mechanism-of-action data and a specific mechanistic hypothesis for renal tubular acidosis, distinguishing it from the tyrosinemia-related kidney effects
- Targeted literature and trial searches (including case reports and preclinical studies) for nitisinone in renal tubular acidosis
- The package insert warnings and contraindications, which are needed before any safety screening, with particular attention to kidney disease and blood-count effects
- Clarification of the regulatory position
- Route and formulation compatibility assessment (currently capsules only)

<!-- review:begin nz-lic-20261106-nitisinone-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the regulatory position, since all three New Zealand authorisations are valid" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-nitisinone-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "since all three New Zealand authorisations are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism-of-action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Nityr (nitisinone) prescribing information, Cycle Pharmaceuticals Ltd.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=00fd1905-27e4-420e-8dc5-a69e4ddc1526) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Orfadin (nitisinone) prescribing information, Swedish Orphan Biovitrum AB (publ)](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=00307f42-748d-4227-8c6f-ed5f0a89ae0a) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Nitisinone (LogixX Pharma) added as a quotation | Added a sourced section | [Nitisinone (LogixX Pharma) — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/NitisinoneDiPharmacap.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

