---
layout: default
title: Raltegravir Potassium
parent: Model Prediction Only (L5)
nav_order: 469
evidence_level: L5
indication_count: 3
drugbank_id: DB06817
monitor_inn: "Raltegravir"
predicted_indications: ["feline acquired immunodeficiency syndrome", "simian immunodeficiency virus infection", "neurodevelopmental disorder with ataxic gait, absent speech, and decreased cortical white matter"]
last_modified_at: 2026-12-22
description: "Raltegravir Potassium: predicted new indication Feline acquired immunodeficiency syndrome (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Raltegravir Potassium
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

## Raltegravir Potassium: Feline acquired immunodeficiency syndrome
{: .text-alpha }

## One-Sentence Summary

Raltegravir potassium is an antiretroviral medicine that blocks the strand transfer step of retroviral integrase.
The TxGNN model predicts it may be relevant to **feline acquired immunodeficiency syndrome**, with a score of 0.9978.
No clinical trials and no publications were found for this specific disease, so the prediction rests on model output and mechanistic reasoning only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Feline acquired immunodeficiency syndrome |
| TxGNN Prediction Score | 0.9978 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Number of Authorizations | 4 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for raltegravir potassium: "Raltegravir is an HIV-1 antiviral drug. […] Raltegravir inhibits the catalytic activity of HIV-1 integrase, an HIV-1 encoded enzyme that is required for viral replication. Inhibition of integrase prevents the covalent insertion, or integration, of unintegrated linear HIV-1 DNA into the host cell genome preventing the formation of the HIV-1 provirus." ([DailyMed: Isentress (raltegravir) prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=7e659505-c902-4906-9461-1cc83e2236d2), label version 2026-09-16; accessed 2026-12-21.) Based on what is known, raltegravir is an HIV-1 integrase strand transfer inhibitor. This class stops the virus from inserting its genetic material into the host cell's DNA.

Feline immunodeficiency virus (FIV) is a lentivirus, as HIV is, and it has its own integrase enzyme. Because the two enzymes are structurally related, there is a plausible reason to think the drug could act on FIV. This is reasoning by analogy only. Activity against FIV integrase has not been shown in the data compiled for this report, and it would need to be confirmed in laboratory testing before any further step.

The score is a computational output. It is not backed by any retrieved clinical trial or publication for this disease.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for feline acquired immunodeficiency syndrome.

For context, a separate prediction in the same list, simian immunodeficiency virus infection (also scored 0.9978), has preclinical literature, including raltegravir-based regimens in SIV-infected macaques. That work concerns a different virus and a different host species, so it does not count as evidence for the feline disease. It is mentioned only because it shows that raltegravir can act on a related animal lentivirus in research models.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2324059 | Isentress | Raltegravir potassium | Tab 400 mg | Yes |
| 2736004 | Isentress | Raltegravir potassium | Tab 400 mg | Yes |
| 2562960 | Isentress HD | Raltegravir potassium | Tab 600 mg | Yes |
| 2736012 | Isentress HD | Raltegravir potassium | Tab 600 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

Please refer to the package insert for safety information. No drug interaction records were found in the data compiled for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is plausible in principle because FIV and HIV are both lentiviruses with an integrase enzyme. However, no trials or publications address feline acquired immunodeficiency syndrome, so the high score is not supported by any empirical evidence. The product is also a human medicine, and the data compiled for this report contain no information on veterinary use.

**To proceed, the following is needed:**
- Laboratory data showing raltegravir activity against FIV integrase
- Any published animal or veterinary studies of integrase inhibitors in feline infection
- Mechanism of action data from a drug database
- Package insert warnings and contraindications from Medsafe
- Review of whether a human medicine is relevant to a veterinary indication

<!-- review:begin log -->

## Review Log

Below is the review log for this page. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-12-21 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Isentress (raltegravir) prescribing information, A-S Medication Solutions](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=7e659505-c902-4906-9461-1cc83e2236d2) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

