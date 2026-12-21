---
layout: default
title: Amantadine Hydrochloride
parent: Model Prediction Only (L5)
nav_order: 31
evidence_level: L5
indication_count: 4
drugbank_id: DB00915
monitor_inn: "Amantadine"
predicted_indications: ["Rasmussen subacute encephalitis", "transaldolase deficiency", "myelitis", "PLA2G6-associated neurodegeneration"]
last_modified_at: 2026-12-22
description: "Amantadine Hydrochloride: predicted new indication Rasmussen subacute encephalitis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Amantadine Hydrochloride
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **4** 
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

## Amantadine Hydrochloride: Rasmussen subacute encephalitis
{: .text-alpha }

## One-Sentence Summary

Amantadine hydrochloride is an established medicine marketed in New Zealand as Symmetrel 100 mg capsules.
The TxGNN model predicts it may be useful for **Rasmussen subacute encephalitis**.
No clinical trials or publications in the data compiled for this report address this disease, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Rasmussen subacute encephalitis |
| TxGNN Prediction Score | 0.9948 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Number of Authorizations | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for amantadine hydrochloride: "The mechanism by which amantadine exerts efficacy in the treatment of dyskinesia in patients with Parkinson's disease or as adjunctive treatment to levodopa/carbidopa in patients with Parkinson's disease experiencing 'off' episodes is unknown. Amantadine is a weak uncompetitive antagonist of the NMDA receptor." ([DailyMed: Gocovri (amantadine) prescribing information, Supernus Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2bee0631-0028-1314-e063-6394a90aaaed), label version 2026-10-05; accessed 2026-12-21.) Amantadine is generally described as an NMDA receptor antagonist with dopaminergic effects.

Rasmussen encephalitis is a chronic, inflammatory brain disease affecting one hemisphere, with difficult-to-control seizures. Blocking NMDA receptors could in theory reduce glutamate-mediated excitotoxicity and neuroinflammation, which is a plausible but unproven link.

This is a computational prediction only. No clinical or literature data support it. The high score should not be read as evidence of benefit.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 204749 | Symmetrel | Amantadine hydrochloride | Cap 100 mg | Yes |
| 788589 | Symmetrel | Amantadine hydrochloride | Cap 100 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is very high (0.9948), but no trials or publications study amantadine in Rasmussen subacute encephalitis. The evidence level is therefore L5, and the mechanistic rationale is theoretical.

**To proceed, the following is needed:**
- A systematic search for case reports, preclinical studies or trials of amantadine or NMDA antagonists in Rasmussen encephalitis
- Mechanism of action data for amantadine, to support the mechanistic-link analysis
- Medsafe package insert warnings and contraindications, so that safety screening can be done
- Expert neurology and epilepsy review of whether the proposed mechanism is clinically meaningful for this disease

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Gocovri (amantadine) prescribing information, Supernus Pharmaceuticals, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=2bee0631-0028-1314-e063-6394a90aaaed) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

