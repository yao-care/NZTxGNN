---
layout: default
title: Lorazepam
parent: Model Prediction Only (L5)
nav_order: 278
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-24
monitor_inn: "LORAZEPAM"
predicted_indications: ["trigeminal nerve neoplasm"]
description: "Lorazepam: predicted new indication Trigeminal nerve neoplasm (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Lorazepam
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

## Lorazepam: Trigeminal nerve neoplasm
{: .text-alpha }

## One-Sentence Summary

Lorazepam is a benzodiazepine originally used for anxiety disorder and seizure conditions such as status epilepticus, absence epilepsy and Lennox-Gastaut syndrome.
The TxGNN model's top-ranked prediction is **trigeminal nerve neoplasm**, but **no clinical trials and no publications** support it, so it is a model-only signal.
Among the other top-10 predictions, **insomnia** has the most supporting evidence (older small clinical studies and reviews).

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Trigeminal nerve neoplasm |
| TxGNN Prediction Score | 0.9987 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for lorazepam: "Lorazepam exerts its effect for the treatment of anxiety disorders through binding to the benzodiazepine site of the gamma-aminobutyric acid-A (GABA A ) receptors in the brain and enhances GABA-mediated synaptic inhibition." ([DailyMed: Loreev Xr (lorazepam) prescribing information, Almatica Pharma LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=227734c1-bf01-9607-73ea-5a1f38a89bd9), label version 2025-10-08; accessed 2026-11-19.) Lorazepam is known to be a benzodiazepine that enhances GABA-A receptor-mediated inhibition, producing anxiolytic, sedative and anticonvulsant effects. This is general pharmacology rather than data from this report's sources.

For the top-ranked prediction, trigeminal nerve neoplasm, there is no plausible disease-modifying link. Lorazepam has no known antitumour mechanism. At most it could offer symptomatic relief (anxiolysis, sedation, antiemetic use) in oncology care, which is not treatment of the tumour. This prediction is most likely a TxGNN model (deep learning) artifact.

Several lower-ranked predictions are mechanistically more coherent, because they relate to the drug's existing sedative and anticonvulsant uses:

| Rank | Predicted Indication | Score | Evidence Level | Assessment |
|------|------|------|------|------|

## Clinical Trial Evidence

Currently no related clinical trials are registered for trigeminal nerve neoplasm. No registered trials were found for any of the other top-10 predicted indications either.

## Literature Evidence

For trigeminal nerve neoplasm, currently no related literature is available. The table below shows the most relevant literature for the next-ranked prediction with direct lorazepam data, **insomnia**. Several of these items are not directly about lorazepam, and the design of the older studies could not be confirmed from titles alone.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [10220122](https://pubmed.ncbi.nlm.nih.gov/10220122/) | 1999 | Clinical study | Int Clin Psychopharmacol | Lorazepam 0.5 mg three times daily (24-hour treatment) compared with 1.5 mg at bedtime in primary insomnia |
| [3280615](https://pubmed.ncbi.nlm.nih.gov/3280615/) | 1988 | Double-blind crossover study (8 patients) | J Clin Pharmacol | Lorazepam 2 mg performed better than flurazepam 30 mg on most sleep parameters in chronic insomniacs |
| [30625122](https://pubmed.ncbi.nlm.nih.gov/30625122/) | 2018 | Review | Med Lett Drugs Ther | Overview of drugs for chronic insomnia; benzodiazepines are generally limited by tolerance, dependence and next-day impairment |
| [36692463](https://pubmed.ncbi.nlm.nih.gov/36692463/) | 2023 | Meta-analysis | Acta Pharm | Tranquilizers in elderly patients with chronic non-communicable diseases: dose, outcomes and adverse effects |
| [35087274](https://pubmed.ncbi.nlm.nih.gov/35087274/) | 2022 | Review | J Multidiscip Healthc | Efficacy, safety and drug interactions of insomnia therapy in COVID-19 patients |
| [23330992](https://pubmed.ncbi.nlm.nih.gov/23330992/) | 2013 | Review | Expert Opin Drug Metab Toxicol | Pharmacokinetics of anxiolytic drugs |

For seizure-related predictions, the literature mainly supports benzodiazepines, including lorazepam, for acute seizures, seizure clusters and status epilepticus (for example the RAMPART trial, [22335736](https://pubmed.ncbi.nlm.nih.gov/22335736/), and the review [35971024](https://pubmed.ncbi.nlm.nih.gov/35971024/)). This is indirect for reflex seizure subtypes, and status epilepticus is already an original indication.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2139022 | Ativan | Lorazepam | Tab 1 mg | Yes |
| 250120 | Ativan | Lorazepam | Tab 2.5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-lorazepam-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for lorazepam. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Following a single 3 mg dose of LOREEV XR under fasted conditions, the median time to attain C max (T max ) is 14 hours, with a range of 7 to 24 hours." |
| Distribution | "Following a single 3 mg dose of LOREEV XR under fasted conditions, the mean apparent volume of distribution is approximately 117 L. At clinically relevant concentrations, lorazepam is approximately 85% bound to plasma proteins." |
| Elimination | "Oral mean plasma clearance (CL/F) is about 72 mL/min in adults following a single 3 mg dose of LOREEV XR and the mean elimination half-life of lorazepam is approximately 20.2 ± 7.2 hours." |
| Excretion | "Lorazepam glucuronide is excreted in the urine." |

Source: [DailyMed: Loreev Xr (lorazepam) prescribing information, Almatica Pharma LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=227734c1-bf01-9607-73ea-5a1f38a89bd9), label version 2025-10-08; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-lorazepam-1 -->

<!-- review:begin nz-lsmpc-20261225-lorazepam-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Ativan, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> ATIVAN (lorazepam) is indicated for:
> 1. Short-term treatment in adults:
> Moderate to severe anxiety or treatment of insomnia associated with anxiety.

Source: [Ativan — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/Ativantab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2139022; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-lorazepam-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available in the data compiled for this report. Please refer to the package insert for safety information.

- **Disease contraindications (from knowledge-graph data, not label text)**: liver failure, liver disease, hepatic encephalopathy and hepatic coma; kidney disease; respiratory failure; obstructive sleep apnea and other sleep apnea syndromes; congenital central hypoventilation syndrome; open-angle and angle-closure glaucoma; inherited porphyria and porphyria; substance-related disorder and substance abuse/dependence; gallbladder disease; and several psychiatric entries (neurotic disorder, dysthymic disorder, anxiety disorder). The appearance of anxiety disorder in this list conflicts with its status as an original indication, so these entries should be verified against the official label.
- **Drug interactions**: 100 interactions were identified. Major ones include **morphine** (including liposomal morphine), where combined central nervous system and respiratory depression is the main concern. Moderate ones include bupropion, dronabinol, nabilone, metoclopramide, opium, sibutramine and teduglutide. The remaining listed interactions are minor (mainly antacids such as magnesium and aluminium salts and calcium carbonate) or of unknown severity.
- **Other safety-relevant literature**: propylene glycol toxicity has been reported with intravenous lorazepam infusion (PMID 22926232), and the retrieved literature highlights tolerance, dependence and withdrawal as class concerns.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The top prediction, trigeminal nerve neoplasm, has a very high score from the TxGNN model (deep learning) (0.9987) but no trials, no literature and no plausible antitumour mechanism. The score may reflect similarities the model learned between related diseases, not biological evidence.

<!-- review:begin nz-lic-20261106-lorazepam-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The score may reflect similarities the model learned between related diseases, not biological evidence. The drug is marketed in New Zealand, with 2 of 2 licences valid." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-lorazepam-1 -->

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (a blocking gap for safety screening)
- Mechanism of action data from DrugBank
- Confirmation of the design and quality of the older insomnia studies (PMIDs 10220122 and 3280615), and a comparison against current insomnia guidance
- Direct clinical evidence for any seizure subtype extension, such as reading epilepsy

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "The drug is marketed in New Zealand, with 2 of 2 licences valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Loreev Xr (lorazepam) prescribing information, Almatica Pharma LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=227734c1-bf01-9607-73ea-5a1f38a89bd9) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Loreev Xr (lorazepam) prescribing information, Almatica Pharma LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=227734c1-bf01-9607-73ea-5a1f38a89bd9) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Ativan added as a quotation | Added a sourced section | [Ativan — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/a/Ativantab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

