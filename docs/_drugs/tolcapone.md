---
layout: default
title: Tolcapone
parent: Model Prediction Only (L5)
nav_order: 455
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
description: "Tolcapone: predicted new indication Rasmussen subacute encephalitis (evidence level L5). Approved use: Parkinson disease (and related parkinsonian syndromes)"
monitor_inn: "TOLCAPONE"
predicted_indications: ["Rasmussen subacute encephalitis", "myelitis", "PLA2G6-associated neurodegeneration", "transaldolase deficiency", "fructose-1,6-bisphosphatase deficiency", "Lewy body dementia", "X-linked intellectual disability-ataxia-apraxia syndrome", "polymicrogyria, perisylvian, with cerebellar hypoplasia and arthrogryposis", "X-linked intellectual disability-cerebellar hypoplasia syndrome", "paralysis agitans, juvenile, of Hunt"]
---

# Tolcapone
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

## Tolcapone: From Parkinson Disease to Rasmussen Subacute Encephalitis
{: .text-alpha }

## One-Sentence Summary

Tolcapone is a COMT inhibitor originally used for Parkinson disease and related parkinsonian syndromes.
The TxGNN model predicts it may be effective for **Rasmussen subacute encephalitis**,
but there are currently **0 clinical trials** and **0 publications** supporting this prediction, so it rests on model output alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Parkinson disease (and related parkinsonian syndromes) |
| Predicted New Indication | Rasmussen subacute encephalitis |
| TxGNN Prediction Score | 0.9993 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Tolcapone is a catechol-O-methyltransferase (COMT) inhibitor. This is based on its known drug class only. According to the Mechanism of Action section of the US FDA-approved prescribing information for tolcapone: "Tolcapone is a selective and reversible inhibitor of catechol- O -methyltransferase (COMT). In mammals, COMT is distributed throughout various organs. The highest activities are in the liver and kidney. COMT also occurs in the heart, lung, smooth and skeletal muscles, intestinal tract, reproductive organs, various glands, adipose tissue, skin, blood cells and neuronal tissues, especially in glial cells." ([DailyMed: Tasmar (tolcapone) prescribing information, Bausch Health US LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a0e47a9d-78e7-4523-983a-aa259f221736), label version 2020-10-02; accessed 2026-11-19.) Its established role is in Parkinson disease, where blocking COMT prolongs the effect of levodopa-based dopaminergic therapy.

Rasmussen encephalitis is an immune-mediated, inflammatory epilepsy that affects one brain hemisphere. It has no obvious connection to COMT inhibition or dopaminergic pathways. The high score (0.9993) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. No mechanistic rationale is supported by the available data.

Other top-ranked predictions are also unsupported by trials or literature. Two are worth noting:
- **Lewy body dementia** (score 0.9964) is an alpha-synucleinopathy closely related to Parkinson disease, so a dopaminergic rationale is plausible. The only supplied publication is a preclinical iPSC organoid study that did not test tolcapone.
- **Paralysis agitans, juvenile, of Hunt** (score 0.9952) is a historical term for juvenile-onset parkinsonism. It is likely an overlap with the existing label rather than a true new indication.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for Rasmussen subacute encephalitis.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 487236 | Tasmar | Tolcapone | Tab 100 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-tolcapone-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for tolcapone. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Pharmacokinetics | "Effect on the Pharmacokinetics of Levodopa and its Metabolites: When tolcapone is administered together with levodopa/carbidopa, it increases the relative bioavailability (AUC) of levodopa by approximately twofold. This is due to a decrease in levodopa clearance resulting in a prolongation of the terminal elimination half-life of levodopa (from approximately 2 hours to 3.5 hours). In general, the average peak levodopa plasma concentration (C max ) and the time of its occurrence (T max ) are unaffected. The onset of effect occurs after the first administration and is maintained during long-term treatment." |

Source: [DailyMed: Tasmar (tolcapone) prescribing information, Bausch Health US LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a0e47a9d-78e7-4523-983a-aa259f221736), label version 2020-10-02; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-tolcapone-1 -->

<!-- review:begin nz-lsmpc-20261225-tolcapone-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Tasmar, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> TASMAR is indicated for use in combination with levodopa/benserazide and levodopa/carbidopa in Parkinson's disease, including both fluctuating and non-fluctuating patients.

Source: [Tasmar — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/Tasmartab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 487236; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-tolcapone-1 -->

## Safety Considerations

- **Knowledge graph contraindication signals** (from drug-disease relationships, not label text): liver disease, gallbladder disease, melanoma, hypotensive disorder, rhabdomyolysis, nodular fasciitis, tardive dyskinesia, lingual-facial-buccal dyskinesia.
- **Drug Interactions**: 65 interactions were identified. Among those listed, the one major interaction is with **methylene blue**. Moderate interactions include epinephrine, morphine, opium, codeine, dronabinol, nabilone, naltrexone, metoclopramide, promethazine, chlorpheniramine, cetirizine, dextromethorphan and ethanol. Warfarin and dicoumarol are minor. Omeprazole is of unknown severity.

Package insert warnings and contraindications were not available. Please refer to the package insert for full safety information. Tolcapone is also known to carry a hepatotoxicity warning, which is relevant to any new use.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a model score only, with no clinical trials, no literature and no plausible mechanistic link between COMT inhibition and Rasmussen encephalitis. Its hepatotoxicity profile raises the bar for any new use.

<!-- review:begin nz-lic-20261106-tolcapone-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Tolcapone is also no longer actively authorized in New Zealand, and its hepatotoxicity profile raises the bar for any new use." Removed: it conflicted with the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-tolcapone-2 -->

**To proceed, the following is needed:**
- Package insert warnings and contraindications (Medsafe) to enable safety screening
- Detailed mechanism of action data (e.g., from DrugBank)
- A mechanistic rationale and preclinical evidence linking COMT inhibition to Rasmussen encephalitis
- Consideration of Lewy body dementia as a more biologically plausible candidate for further investigation as a research question

<!-- review:begin nz-lic-20261031-tolcapone-1 -->

> **Review correction (2026-10-31)**: Originally stated: "Consideration of Lewy body dementia as a more biologically plausible candidate for further investigation as a research question / Clarification of the New Zealand regulatory pathway, since the only licence is cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-tolcapone-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "Clarification of the New Zealand regulatory pathway, since the only licence is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Tolcapone is also no longer actively authorized in New Zealand, and i" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism of action data are not available in the data compiled for this report, so this is based on its known drug class only" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt (revised 2026-11-20; earlier version kept in the record) | [DailyMed: Tasmar (tolcapone) prescribing information, Bausch Health US LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a0e47a9d-78e7-4523-983a-aa259f221736) |
| 2026-12-24 | Pharmacokinetics section added (Pharmacokinetics), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Tasmar (tolcapone) prescribing information, Bausch Health US LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=a0e47a9d-78e7-4523-983a-aa259f221736) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Tasmar added as a quotation | Added a sourced section | [Tasmar — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/Tasmartab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

