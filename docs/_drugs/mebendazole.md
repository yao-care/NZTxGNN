---
layout: default
title: Mebendazole
parent: Model Prediction Only (L5)
nav_order: 281
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-19
monitor_inn: "MEBENDAZOLE"
predicted_indications: ["acne (disease)"]
description: "Mebendazole: predicted new indication Acne (disease) (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Mebendazole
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

## Mebendazole: Acne (disease)
{: .text-alpha }

## One-Sentence Summary

Mebendazole is a benzimidazole anthelmintic originally used to treat intestinal worm infections (enterobiasis, ascaridiasis and trichuriasis).
The TxGNN model predicts it may be effective for **acne**, but there are **0 clinical trials** and only **1 publication** (an unrelated case report) behind this prediction, so the evidence is very weak.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Acne (disease) |
| TxGNN Prediction Score | 0.9920 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for mebendazole: "Mebendazole, a benzimidazole, is an anthelmintic. […] Mebendazole interferes with cellular tubulin formation in the helminth and causes ultrastructural degenerative changes in its intestine. As a result, its glucose uptake and the digestive and reproductive functions are disrupted, leading to immobilization, inhibition of egg production and death of the helminth." ([DailyMed: Vermox (mebendazole) prescribing information, Janssen Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a720c424-517a-461b-8e13-6c37caf8aa3f), label version 2021-10-05; accessed 2026-11-19.) Mebendazole is generally understood to be a benzimidazole anthelmintic that inhibits parasite tubulin polymerisation, and its efficacy against intestinal nematodes is established.

Any link to acne is speculative. Antiproliferative or anti-inflammatory effects (for example via tubulin or hedgehog signalling) have been proposed in principle, but nothing in the supplied data supports them. The only basis for this prediction is the high TxGNN TxGNN model (deep learning) score. The link has not been biologically validated, and no similarity analysis between the original and new indications is available.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [7072899](https://pubmed.ncbi.nlm.nih.gov/7072899/) | 1982 | Case report | Am J Trop Med Hyg | Report of human proliferative sparganosis in Venezuela. The patient had acne-like skin lesions as a symptom of the parasitic infection. This is not evidence of treating acne. |

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 239852 | Vermox | Mebendazole | Oral liq 100 mg per 5 ml | No |
| 258040 | Vermox | Mebendazole | Tab 100 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-mebendazole-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for mebendazole. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Following oral administration of VERMOX™ CHEWABLE 500 mg tablet, the majority of the dose remains in the gastrointestinal tract where it exerts an anthelmintic effect locally. Dosing the VERMOX™ CHEWABLE 500 mg tablet with a high fat meal increases the bioavailability of mebendazole." |
| Distribution | "The plasma protein binding of mebendazole is 90 to 95%. The volume of distribution is 1 to 2 L/kg, indicating that absorbed mebendazole penetrates areas outside the vascular space." |
| Metabolism | "Orally administered mebendazole is extensively metabolized primarily by the liver. Plasma concentrations of its major metabolites (hydrolyzed and reduced forms of mebendazole) are higher than those of mebendazole." |
| Elimination | "Mebendazole, the conjugated forms of mebendazole, and its metabolites likely undergo some degree of enterohepatic recirculation. The apparent elimination half-life after an oral dose ranges from 3 to 6 hours in most patients." |

Source: [DailyMed: Vermox (mebendazole) prescribing information, Janssen Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a720c424-517a-461b-8e13-6c37caf8aa3f), label version 2021-10-05; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-mebendazole-1 -->

## Safety Considerations

- **Contraindication signals from the knowledge graph** (not label text): liver disease and gallbladder disease.
- **Drug Interactions** (10 recorded; mostly moderate):
  - Moderate: metronidazole, iodide I-131, iodide I-123, phenobarbital, carbamazepine, ritonavir, fosphenytoin, phenytoin, primidone
  - Minor: cimetidine

Package insert warnings and contraindications were not available. Please refer to the package insert for full safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a model score, with no clinical trials, no relevant literature and no documented mechanism linking mebendazole to acne. The one publication retrieved is an unrelated parasitic infection case report.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe (a blocking gap for safety screening)
- Mechanism of action data, for example from DrugBank
- Mechanistic or preclinical evidence supporting an effect in acne
- A literature and trial search targeted at mebendazole in acne or related skin conditions
- Assessment of route compatibility (oral formulations only are currently marketed; acne treatment would need to be evaluated for oral versus topical use)
- Review of the liver and gallbladder disease contraindication signals and the enzyme-inducer interactions (e.g. phenytoin, carbamazepine) for any long-term dosing scenario

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-19 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Vermox (mebendazole) prescribing information, Janssen Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a720c424-517a-461b-8e13-6c37caf8aa3f) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Vermox (mebendazole) prescribing information, Janssen Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a720c424-517a-461b-8e13-6c37caf8aa3f) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

