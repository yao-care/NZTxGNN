---
layout: default
title: Dorzolamide
parent: Model Prediction Only (L5)
nav_order: 165
evidence_level: L5
indication_count: 7
last_modified_at: 2026-11-24
monitor_inn: "dorzolamide"
predicted_indications: ["hypotrichosis simplex of the scalp", "congenital hypotrichosis milia", "alopecia", "diffuse alopecia areata", "congestive heart failure", "acute pulmonary heart disease", "respiratory failure"]
description: "Dorzolamide: predicted new indication Hypotrichosis simplex of the scalp (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Dorzolamide
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **7** 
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

## Dorzolamide: Hypotrichosis simplex of the scalp
{: .text-alpha }

## One-Sentence Summary

Dorzolamide is a topical carbonic anhydrase inhibitor, originally used to lower eye pressure in open-angle glaucoma and ocular hypertension.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Hypotrichosis simplex of the scalp |
| TxGNN Prediction Score | 0.9995 |
| Evidence Level | L5 (model prediction only) |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for dorzolamide: "Carbonic anhydrase (CA) is an enzyme found in many tissues of the body including the eye. It catalyzes the reversible reaction involving the hydration of carbon dioxide and the dehydration of carbonic acid. […] Dorzolamide hydrochloride ophthalmic solution contains dorzolamide hydrochloride, an inhibitor of human carbonic anhydrase II." ([DailyMed: Dorzolamide Hydrochloride Ophthalmic Solution (dorzolamide hydrochloride) prescribing information, Micro Labs Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4698e4e1-c5f6-4db1-9328-74464a85afea), label version 2026-11-14; accessed 2026-11-19.) Dorzolamide is a carbonic anhydrase inhibitor. Its pharmacological targets include carbonic anhydrases 1, 7, 12 and 14. In the eye, it is understood to inhibit carbonic anhydrase II in the ciliary processes, which reduces aqueous humour production and lowers intraocular pressure (IOP). This is established for open-angle glaucoma and ocular hypertension.

Primary hereditary glaucoma is also a disease of raised IOP. A drug that reduces aqueous humour production is therefore mechanistically plausible, and this likely explains the high model score. However, hereditary forms often have structural drainage-angle abnormalities, and the data compiled for this report contain no study of dorzolamide in this setting. The score is a computational association, not clinical proof.

They are supported by Phase 3 and Phase 4 trials and systematic reviews, but they are not new indications.

## Clinical Trial Evidence

Currently no related clinical trials registered for primary hereditary glaucoma.

## Literature Evidence

Currently no related literature available for primary hereditary glaucoma.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2398354 | Dortimopt | Dorzolamide with timolol | Eye drops 2% with timolol 0.5% | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

The product is ophthalmic only.

<!-- review:begin nz-lic-20261106-dorzolamide-2 -->

> **Review correction (2026-11-06)**: Originally stated: "The only New Zealand authorization is a fixed combination with timolol, and it is cancelled. The product is ophthalmic only." Removed: it described the products as single-ingredient or combination products in a way that did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-dorzolamide-2 -->

<!-- review:begin nz-pk-20261224-dorzolamide-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for dorzolamide (listed in the United States as dorzolamide hcl). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "When topically applied, dorzolamide reaches the systemic circulation. To assess the potential for systemic carbonic anhydrase inhibition following topical administration, drug and metabolite concentrations in RBCs and plasma and carbonic anhydrase inhibition in RBCs were measured. Dorzolamide accumulates in RBCs during chronic dosing as a result of binding to CA-II." |

Source: [DailyMed: dorzolamide hcl prescribing information, Bausch & Lomb Incorporated](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8417d162-65a1-4266-bca7-707af1193bf3), label version 2026-06-29; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-dorzolamide-1 -->

## Safety Considerations

- Many of these are typical of beta-blockers, so they may relate to timolol in the combination product rather than to dorzolamide alone. This should be confirmed against the product label.
- **Drug interactions:** No specific drug-drug interactions were identified. The data list only dorzolamide's pharmacological targets (carbonic anhydrases 1, 7, 12 and 14).

The package insert warnings and contraindications could not be retrieved, so please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction has a very high model score and a plausible IOP-lowering mechanism, but no trial or literature evidence supports it (L5).

<!-- review:begin nz-lic-20261031-dorzolamide-1 -->

> **Review correction (2026-10-31)**: Originally stated: "The prediction has a very high model score and a plausible IOP-lowering mechanism, but no trial or literature evidence supports it (L5). The only New Zealand licence is cancelled, so there is currently no marketed product." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-dorzolamide-1 -->

**To proceed, the following is needed:**
- Clinical or literature evidence of dorzolamide in primary hereditary (including congenital or juvenile) glaucoma, such as paediatric or genetic-subtype studies
- Mechanism of action data (MOA) to support the mechanistic-link analysis
- The Medsafe package insert warnings and contraindications, to complete safety screening
- Clarification of availability, since the only product is a timolol fixed combination
- Route and formulation compatibility assessment for the proposed use

<!-- review:begin nz-lic-20261106-dorzolamide-3 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of availability, since the licence is cancelled and the only product is a timolol fixed combination" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-dorzolamide-3 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "The only New Zealand licence is cancelled, so there is currently no marketed product" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "The only New Zealand authorization is a fixed combination with timolol, and it is cancelled" | Corrected | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "the licence is cancelled and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Dorzolamide Hydrochloride Ophthalmic Solution (dorzolamide hydrochloride) prescribing information, Micro Labs Limited](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=4698e4e1-c5f6-4db1-9328-74464a85afea) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: dorzolamide hcl prescribing information, Bausch & Lomb Incorporated](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8417d162-65a1-4266-bca7-707af1193bf3) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

