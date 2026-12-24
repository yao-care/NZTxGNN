---
layout: default
title: Olopatadine
parent: Model Prediction Only (L5)
nav_order: 337
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-24
monitor_inn: "OLOPATADINE"
predicted_indications: ["rosacea conjunctivitis"]
description: "Olopatadine: predicted new indication Rosacea conjunctivitis (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Olopatadine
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

## Olopatadine: Rosacea conjunctivitis
{: .text-alpha }

## One-Sentence Summary

Olopatadine is an antihistamine eye drop originally used for allergic rhinitis, vasomotor rhinitis and several forms of allergic conjunctivitis (atopic, papillary and vernal).
The TxGNN model predicts it may be effective for **rosacea conjunctivitis**, but there are currently **0 clinical trials** and **0 publications** supporting this direction, so the prediction rests on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Rosacea conjunctivitis |
| TxGNN Prediction Score | 0.9941 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for olopatadine: "Olopatadine is a histamine H 1 receptor antagonist. The antihistaminic activity of olopatadine has been documented in isolated tissues, animal models, and humans." ([DailyMed: olopatadine hydrochloride prescribing information, Apotex Corp.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3aa27224-7b72-38eb-0c21-b8d73525ee85), label version 2026-09-15; accessed 2026-11-19.) Based on known information, olopatadine is a selective histamine H1 receptor antagonist with mast cell stabilizing activity. Its efficacy in allergic and atopic conjunctivitis, including the papillary and vernal forms, is established. Mechanistically it may be applicable to rosacea conjunctivitis, but this has not been confirmed.

Rosacea-associated conjunctivitis (ocular rosacea) is driven mainly by meibomian gland dysfunction, tear film instability and inflammation. The inflammation involves innate immune activation, MMP-9 and Demodex-related mechanisms, rather than classical IgE-mediated histamine release. A plausible but unproven overlap exists through mast cell involvement and ocular surface inflammation, which could give symptomatic benefit for itching or redness. It is unlikely to address the underlying causes.

The very high TxGNN score (0.9941) is a computational prediction. It is probably driven by network proximity to other conjunctivitis indications and is not backed by any clinical or published evidence in the data compiled for this report. Because the original mechanism data are missing, the mechanistic link also cannot be cross-checked against the source record.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2588048 | Olopatadine Teva | Olopatadine | Eye drops 0.1% | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

The only dosage form on record is an ophthalmic one (eye drops 0.1%), which fits an ocular indication.

<!-- review:begin nz-pk-20261224-olopatadine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for olopatadine (listed in the United States as olopatadine hydrochloride). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Healthy Subjects: Olopatadine was absorbed with individual peak plasma concentrations observed between 30 minutes and 1 hour after twice daily intranasal administration of olopatadine hydrochloride nasal solution (nasal spray). The mean ( ± SD) steady-state peak plasma concentration (C max ) of olopatadine was 16.0 ± 8.99 ng/mL." |
| Distribution | "The protein binding of olopatadine was moderate at approximately 55% in human serum, and independent of drug concentration over the range of 0.1 to 1000 ng/mL. Olopatadine was bound predominately to human serum albumin." |
| Elimination | "The plasma elimination half-life of olopatadine is 8 to 12 hours. Olopatadine is mainly eliminated through urinary excretion." |
| Metabolism | "Olopatadine is not extensively metabolized. Based on plasma metabolite profiles following oral administration of [ 14 C] olopatadine, at least six minor metabolites circulate in human plasma." |

Source: [DailyMed: olopatadine hydrochloride prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=272e8f56-ee4e-456f-ab98-3e40f657c630), label version 2024-05-10; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-olopatadine-1 -->

## Safety Considerations

- **Contraindications (from the knowledge graph, not label text)**: The TxGNN knowledge graph links olopatadine to contraindications in the following disease areas: lower respiratory tract disease, paranasal sinus disease, nasal cavity disease and upper respiratory tract disease. These should be verified against the product label before they are relied on.
- **Drug Interactions**: The interaction query returned 100 records, all from DDInter with severity unclassified. Examples include pantoprazole, omeprazole, lansoprazole, cimetidine, doxycycline, tetracycline, metformin, simvastatin, rosuvastatin, prednisone, prednisolone, hydrocortisone, triamcinolone, epinephrine, potassium chloride, sucralfate, rosiglitazone, nystatin, clotrimazole and tegaserod. The clinical significance of these interactions cannot be judged without severity grading, and they are probably of limited relevance to a topical eye formulation.

Please refer to the package insert for warnings and further safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a high model score but no supporting clinical trials or publications (Evidence Level L5). Ocular rosacea is driven mainly by non-allergic mechanisms.

<!-- review:begin nz-lic-20261106-olopatadine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Ocular rosacea is driven mainly by non-allergic mechanisms, and the only New Zealand authorization has been cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-olopatadine-1 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe, which are currently missing and block safety screening
- Mechanism of action data for olopatadine from DrugBank
- A literature and trial search specific to olopatadine in ocular rosacea or meibomian gland dysfunction
- Severity grading of the drug interactions
- A check of whether the prescribing route and a currently available ophthalmic product are suitable in New Zealand
- If the evidence review is favourable, a small proof-of-concept study with an ocular symptom endpoint such as itching or redness

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "and the only New Zealand authorization has been cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: olopatadine hydrochloride prescribing information, Apotex Corp.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3aa27224-7b72-38eb-0c21-b8d73525ee85) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: olopatadine hydrochloride prescribing information, Bryant Ranch Prepack](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=272e8f56-ee4e-456f-ab98-3e40f657c630) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

