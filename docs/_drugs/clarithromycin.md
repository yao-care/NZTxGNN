---
layout: default
title: Clarithromycin
parent: Model Prediction Only (L5)
nav_order: 103
evidence_level: L5
indication_count: 5
monitor_inn: "CLARITHROMYCIN"
predicted_indications: ["hyperamylasemia", "polyclonal hyperviscosity syndrome", "congenital analbuminemia", "punctate epithelial keratoconjunctivitis", "blood group incompatibility"]
last_modified_at: 2026-11-19
description: "Clarithromycin: predicted new indication hyperamylasemia (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Clarithromycin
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

## Clarithromycin: macrolide antibiotic → hyperamylasemia
{: .text-alpha }

## One-Sentence Summary

Clarithromycin is a macrolide antibiotic used against a range of bacterial infections, including respiratory tract and ear infections.
The TxGNN model predicts it may be relevant to **hyperamylasemia**, but there are **no registered clinical trials** and only **1 publication** (a 2004 case report in which the condition appears incidental), so the evidence is very weak.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | hyperamylasemia |
| TxGNN Prediction Score | 0.9935 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for clarithromycin: "Clarithromycin is a macrolide antimicrobial drug. […] Clarithromycin exerts its antibacterial action by binding to the 50S ribosomal subunit of susceptible bacteria resulting in inhibition of protein synthesis." ([DailyMed: clarithromycin prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1d328f5d-73c1-4df7-a3df-71d0e0221181), label version 2026-11-12; accessed 2026-11-19.) Clarithromycin belongs to the macrolide class of antibiotics, which are known to act on bacterial protein synthesis and also to have some anti-inflammatory and immunomodulatory effects.

No established mechanism links clarithromycin to the treatment of hyperamylasemia. The only publication found is a 2004 Japanese case report of a *Mycobacterium abscessus* lung infection in a patient who also had primary macroamylasemia. Clarithromycin was most likely used there as an anti-mycobacterial agent, and the raised amylase was an incidental finding rather than a treatment target. The high score of 0.9935 is a computational output from the model and is not backed by clinical data.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [15228140](https://pubmed.ncbi.nlm.nih.gov/15228140/) | 2004 | Case report | Nihon Kokyuki Gakkai zasshi | A 76-year-old man with *M. abscessus* lung infection who also had primary macroamylasemia; the condition was a coexisting finding, not a studied treatment effect |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2535378 | Klacid | Clarithromycin | Grans for oral liq 250 mg per 5 ml | Yes |
| 2606038 | Klacid | Clarithromycin | Tab 250 mg | Yes |
| 2698056 | Klaricid | Clarithromycin | Tab 250 mg | Yes |
| 2605295 | Klacid | Clarithromycin | Tab 500 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-clarithromycin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for clarithromycin. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Clarithromycin Immediate-Release Tablets The absolute bioavailability of 250 mg clarithromycin tablets was approximately 50%. For a single 500 mg dose of clarithromycin, food slightly delays the onset of clarithromycin absorption, increasing the peak time from approximately 2 to 2.5 hours." |
| Distribution | "Clarithromycin and the 14-OH clarithromycin metabolite distribute readily into body tissues and fluids. There are no data available on cerebrospinal fluid penetration." |

Source: [DailyMed: clarithromycin prescribing information, Sportpharm LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=de33ba3a-9df1-4076-8d5f-b603d2698096), label version 2026-04-17; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-clarithromycin-1 -->

## Safety Considerations

- **Drug Interactions**: The interaction data compiled for this report list 100 interacting drugs. Examples of those rated **Major** include abemaciclib, fentanyl and acalabrutinib. Examples rated **Moderate** include paclitaxel, tramadol, nifedipine, famotidine, formoterol, ethinylestradiol and hydrocortisone.

Please refer to the package insert for other safety information, including warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a model score. No clinical trials exist, and the single publication is a case report in which hyperamylasemia was incidental to an infection treated with clarithromycin. No plausible mechanism links the drug to this condition.

**To proceed, the following is needed:**
- Mechanism of action data and a credible biological rationale for an effect on amylase levels
- Package insert warnings and contraindications from Medsafe for safety screening
- Controlled or observational studies that directly examine clarithromycin in hyperamylasemia

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: clarithromycin prescribing information, PD-Rx Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=1d328f5d-73c1-4df7-a3df-71d0e0221181) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: clarithromycin prescribing information, Sportpharm LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=de33ba3a-9df1-4076-8d5f-b603d2698096) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

