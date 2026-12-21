---
layout: default
title: Phenytoin Sodium
parent: Model Prediction Only (L5)
nav_order: 427
evidence_level: L5
indication_count: 3
drugbank_id: DB00252
monitor_inn: "Phenytoin"
predicted_indications: ["trigeminal nerve neoplasm", "trigeminal neuralgia", "beta-ketothiolase deficiency"]
last_modified_at: 2026-12-22
description: "Phenytoin Sodium: predicted new indication Trigeminal nerve neoplasm (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Phenytoin Sodium
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **3** 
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

## Phenytoin Sodium: Trigeminal nerve neoplasm
{: .text-alpha }

## One-Sentence Summary

Phenytoin sodium is an established anticonvulsant that is marketed in New Zealand in several forms.
The TxGNN model predicts it may be useful for **trigeminal nerve neoplasm**, but the data compiled for this report contain **no clinical trials** and **2 publications**, and neither studies this disease directly.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Trigeminal nerve neoplasm |
| TxGNN Prediction Score | 0.9999 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Number of Authorizations | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for phenytoin sodium: "The precise mechanism by which phenytoin exerts its therapeutic effect has not been established but is thought to involve the voltage-dependent blockade of membrane sodium channels resulting in a reduction in sustained high-frequency neuronal discharges." ([DailyMed: Extended Phenytoin Sodium (phenytoin sodium) prescribing information, Coupler LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=618272bb-eda8-8f65-e063-6394a90a9beb), label version 2026-11-30; accessed 2026-12-21.) Phenytoin is generally known to block voltage-gated sodium channels in a use-dependent way and to stabilise hyperexcitable nerve membranes.

The high score most likely reflects the drug's close association with trigeminal neuralgia, a facial pain syndrome that can accompany lesions of the trigeminal nerve. Sodium channel blockade could in principle ease neuropathic pain. That would be symptomatic relief only. Nothing in the compiled data shows antitumour activity against nerve tumours. The prediction should therefore be read as a signal to investigate, not as evidence of benefit against the tumour itself.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [17997704](https://pubmed.ncbi.nlm.nih.gov/17997704/) | 2007 | Review | Expert Review of Neurotherapeutics | Overview of medical and surgical treatments for trigeminal neuralgia, a facial pain syndrome often linked to compression of the trigeminal nerve root. It does not address tumours of the nerve. |
| [9157801](https://pubmed.ncbi.nlm.nih.gov/9157801/) | 1997 | Case series | Anales Españoles de Pediatría | Review of 14 Sturge-Weber syndrome cases, covering clinical features, course and treatment response. It does not address trigeminal nerve neoplasm. |

Neither publication studies phenytoin in trigeminal nerve neoplasm.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2619431 | Dilantin | Phenytoin sodium | Cap 100 mg | Yes |
| 2619458 | Dilantin | Phenytoin sodium | Cap 30 mg | Yes |
| 391646 | Hospira | Phenytoin sodium | Inj 50 mg per ml, 5 ml ampoule | Yes |
| 2619466 | Dilantin Paediatric | Phenytoin sodium | Oral liq 30 mg per 5 ml | Yes |
| 2619474 | Dilantin Infatab | Phenytoin sodium | Tab 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

Phenytoin sodium is marketed in New Zealand. They cover capsules, a tablet, an oral liquid and an injection (brands include Dilantin and Hospira). The local data carry no approved-indication text for these licences.

## Safety Considerations

Please refer to the package insert for safety information. The data compiled for this report contain no warnings, contraindications or drug interaction records for this drug.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on the model score alone. There are no clinical trials, and neither retrieved publication studies trigeminal nerve neoplasm. The score appears to be driven by the link to trigeminal neuralgia, and nothing shows that phenytoin acts against nerve tumours.

**To proceed, the following is needed:**
- Preclinical or clinical evidence that phenytoin has antitumour activity in trigeminal nerve or related nerve-sheath tumours
- Mechanism-of-action data to test whether any biological link to tumour control exists
- Safety information from the Medsafe package insert (warnings, contraindications, interactions), which is currently missing

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism-of-action data are not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Extended Phenytoin Sodium (phenytoin sodium) prescribing information, Coupler LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=618272bb-eda8-8f65-e063-6394a90a9beb) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

