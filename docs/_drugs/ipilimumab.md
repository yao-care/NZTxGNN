---
layout: default
title: Ipilimumab
parent: Model Prediction Only (L5)
nav_order: 240
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-24
monitor_inn: "IPILIMUMAB"
predicted_indications: ["choroideremia"]
description: "Ipilimumab: predicted new indication Choroideremia (evidence level L5). In New Zealand: 3 Pharmac Schedule items"
---

# Ipilimumab
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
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

## Ipilimumab: Choroideremia
{: .text-alpha }

## One-Sentence Summary

Ipilimumab is an anti-CTLA-4 antibody (immune checkpoint inhibitor) originally used to treat metastatic melanoma.
The TxGNN model predicts it may be effective for **choroideremia**, an inherited retinal degeneration, but this prediction currently has **0 clinical trials** and **0 publications** behind it. The high score is most likely a TxGNN model (deep learning) artifact rather than a real therapeutic signal.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Choroideremia |
| TxGNN Prediction Score | 0.9906 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Ipilimumab blocks CTLA-4 on T cells, which enhances T-cell priming and anti-tumour immunity. This is the basis of its use in melanoma. The data compiled for this report contain no separate detailed mechanism-of-action record.

On review, there is no credible mechanistic link to choroideremia. This condition is a monogenic, X-linked inherited retinal degeneration. Loss of function of the *CHM* gene (REP1 protein) causes progressive chorioretinal atrophy. The disease is not driven by CTLA-4-mediated T-cell checkpoint inhibition, so ipilimumab has no plausible therapeutic target here.

Immune checkpoint blockade could also add risk. Ocular immune-related adverse events such as uveitis could harm a retina that is already vulnerable. The high TxGNN score most likely reflects a TxGNN model (deep learning) artifact, because no clinical or literature evidence supports it.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2701782 | Baxter | Ipilimumab | Inj 1 mg for ECP | Yes |
| 2703238 | Yervoy | Ipilimumab | Inj 5 mg per ml, 10 ml vial | Yes |
| 2703246 | Yervoy | Ipilimumab | Inj 5 mg per ml, 40 ml vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-ipilimumab-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Yervoy, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Melanoma
> YERVOY, as monotherapy, is indicated for the treatment of patients with unresectable or metastatic melanoma in adults, 18 years of age or older.

Source: [Yervoy — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/y/yervoyinj.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2703238; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-ipilimumab-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Immunotherapy (anti-CTLA-4 monoclonal antibody), not a conventional cytotoxic |
| Myelosuppression Risk | Please refer to the package insert warnings and precautions |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Immune-related adverse events (for example liver, thyroid, gastrointestinal, skin and ocular effects); please refer to the package insert for the full monitoring schedule |
| Handling Protection | Please refer to the package insert and local institutional policy |

<!-- review:begin nz-pk-20261224-ipilimumab-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for ipilimumab. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Elimination | "The mean (percent coefficient of variation) terminal half-life (t 1/2 ) was 15.4 days (34%) and then mean (percent coefficient of variation) clearance (CL) was 16.8 mL/h (38%). The CL of ipilimumab was unchanged in presence of anti-ipilimumab antibodies." |

Source: [DailyMed: Yervoy (ipilimumab) prescribing information, E.R. Squibb & Sons, L.L.C.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2265ef30-253e-11df-8a39-0800200c9a66), label version 2026-08-20; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-ipilimumab-1 -->

## Safety Considerations

- **Ocular risk**: Checkpoint blockade may cause immune-related ocular events such as uveitis. This is a particular concern in an already degenerating retina.
- **Drug Interactions**: The interaction screen returned 100 interactions in total. The main ones among those reviewed are:
  - **Major**: anticoagulants, including apixaban, betrixaban, edoxaban, dalteparin, danaparoid, argatroban, bivalirudin and desirudin.
  - **Moderate**: corticosteroids (hydrocortisone, prednisone, prednisolone, dexamethasone, betamethasone, triamcinolone, budesonide), metronidazole, tinidazole, naltrexone, and the statins rosuvastatin and simvastatin.

Please refer to the package insert for other safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has no supporting trials or publications, and the disease biology has no plausible link to CTLA-4 blockade. Immune-related ocular toxicity is a further concern. The high TxGNN score alone does not justify further investment.

**To proceed, the following is needed:**
- Any preclinical or mechanistic evidence linking CTLA-4 pathways to choroideremia pathology
- The Medsafe package insert, to confirm warnings and contraindications (currently unavailable)
- Detailed mechanism-of-action data
- An ocular safety assessment of checkpoint inhibition in inherited retinal disease

<!-- review:begin nz-lic-20261106-ipilimumab-1 -->

> **Review correction (2026-11-06)**: Originally stated: "An ocular safety assessment of checkpoint inhibition in inherited retinal disease / Confirmation of current New Zealand availability, noting that the drug is marketed and all three licences are valid" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ipilimumab-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Confirmation of current New Zealand availability, noting that the drug is marketed and all three licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-24 | Pharmacokinetics section added (Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Yervoy (ipilimumab) prescribing information, E.R. Squibb & Sons, L.L.C.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2265ef30-253e-11df-8a39-0800200c9a66) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Yervoy added as a quotation | Added a sourced section | [Yervoy — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/y/yervoyinj.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

