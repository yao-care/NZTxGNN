---
layout: default
title: Pyridostigmine
parent: Model Prediction Only (L5)
nav_order: 394
drugbank_id: DB00545
evidence_level: L5
indication_count: 4
last_modified_at: 2026-11-24
monitor_inn: "Pyridostigmine"
predicted_indications: ["autoimmune disease of peripheral nervous system", "disease of receptor activity", "hypersplenism (disease)", "atypical hemolytic-uremic syndrome with B factor anomaly"]
description: "Pyridostigmine: predicted new indication Autoimmune disease of peripheral nervous system (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Pyridostigmine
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

## Pyridostigmine: Autoimmune disease of peripheral nervous system
{: .text-alpha }

## One-Sentence Summary

Pyridostigmine is an acetylcholinesterase inhibitor originally used to treat myasthenia gravis and related neuromuscular junction disorders.
Currently there are **no registered clinical trials** and **3 publications** (a review, a case report and a cohort study), none of which evaluate pyridostigmine in a controlled way.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Autoimmune disease of peripheral nervous system |
| TxGNN Prediction Score | 0.9975 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for pyridostigmine: "Pyridostigmine bromide oral solution inhibits the destruction of acetylcholine by cholinesterase and thereby permits freer transmission of nerve impulses across the neuromuscular junction. Pyridostigmine is an analog of neostigmine (Prostigmine TM ), but differs from it in certain clinically significant respects; for example, pyridostigmine is characterized by a longer duration of action and fewer gastrointestinal side effects." ([DailyMed: Pryidostigmine Bromide (pyridostigmine bromide) prescribing information, Rising Pharma Holdings, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=beda905e-005a-439d-ac74-92db4e269780), label version 2022-09-07; accessed 2026-11-19.) Based on known information, pyridostigmine is a reversible acetylcholinesterase inhibitor. By slowing the breakdown of acetylcholine, it increases acetylcholine at the neuromuscular junction. This is the established symptomatic mechanism in myasthenia gravis.

Thymic hyperplasia is a common pathological feature of myasthenia gravis with acetylcholine receptor antibodies. The predicted indication is therefore a subtype of the disease pyridostigmine already treats, and the mechanistic fit is strong. The high score mostly reflects this close relationship rather than a new therapeutic discovery.

The pharmacology data confirm that pyridostigmine targets acetylcholinesterase (ACHE) and butyrylcholinesterase (BCHE).

Other predictions in the ranked list were considered, but they are weaker:
- The literature consists of reviews and maternal pregnancy cohorts, with no controlled neonatal pyridostigmine studies. Neonatal dosing and safety need dedicated evaluation.
- **Autoimmune disease of peripheral nervous system** (0.9975): a broad category driven mainly by myasthenia gravis. It may include Lambert-Eaton myasthenic syndrome and congenital myasthenic syndromes, where cholinesterase inhibitors can help in some subtypes and worsen others (for example slow-channel syndrome).
- Evidence level L4, Hold.
- **Disease of receptor activity** (0.9973): a non-specific ontology grouping that should be mapped to specific diseases before further assessment. MuSK-positive myasthenia gravis patients may respond poorly or adversely to cholinesterase inhibitors.
- **Hypersplenism** and **atypical haemolytic-uraemic syndrome with factor B anomaly** (0.9930 and 0.9922): no plausible mechanistic link, no trials and no literature. These are computational predictions only (L5).

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [25683765](https://pubmed.ncbi.nlm.nih.gov/25683765/) | 2015 | Cohort | Journal of Neurology | Retrospective 2-year outcomes of thymectomy in 39 patients with non-thymomatous, AChR-antibody-positive late-onset generalized MG. It does not evaluate pyridostigmine. |
| [34225443](https://pubmed.ncbi.nlm.nih.gov/34225443/) | 2021 | Review | Molecular Medicine Reports | Review of genomic, phenotypic and epigenetic aspects of MG pathology and autoimmunity, covering neonatal, ocular and generalized forms. |
| [18053719](https://pubmed.ncbi.nlm.nih.gov/18053719/) | 2008 | Case report | Neuromuscular Disorders | MuSK-positive MG with thymus hyperplasia presenting with dropped head syndrome. No controlled evaluation of pyridostigmine. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 251011 | Mestinon | Pyridostigmine bromide | Tab 60 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-pyridostigmine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for pyridostigmine (listed in the United States as pyridostigmine bromide). It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Pyridostigmine bromide is poorly absorbed from the gastrointestinal tract with an absolute bioavailability of 10% to 20%. Following a single oral dose of 105 mg pyridostigmine bromide extended-release tablet in the fed state, the median T max was 10.00 (5.00 – 18.00) hours with medium fat, medium calorie meal and 16.00 (5.00 – 20.00) hours with high fat, high calorie meal." |
| Distribution | "The volume of distribution was about 19 ± 12 liters, indicating that pyridostigmine bromide distributes into tissues. No information on protein binding of pyridostigmine bromide is available." |
| Metabolism | "Pyridostigmine bromide undergoes hydrolysis by cholinesterases and is metabolized in the liver." |
| Excretion | "Pyridostigmine bromide is excreted in the urine as both unchanged drug and its metabolites. The systemic clearance of pyridostigmine bromide is 830 mL/min and the elimination half-life of pyridostigmine bromide is approximately 5.6 hours." |

Source: [DailyMed: pyridostigmine bromide prescribing information, Amneal Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=52d6f195-165a-400b-a13b-489e94bcf0b0), label version 2026-05-13; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-pyridostigmine-1 -->

<!-- review:begin nz-lsmpc-20261225-pyridostigmine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Mestinon, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Myasthenia gravis, paralytic ileus, and postoperative urinary retention.

Source: [Mestinon — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/Mestinontab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 251011; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-pyridostigmine-1 -->

## Safety Considerations

Package insert warnings and contraindications were not available in the data compiled for this report, so please refer to the package insert for label safety information.

- **Contraindications (from knowledge graph, not label text)**: the drug-disease contraindication links in the knowledge graph include kidney disease, pyoureter, asthma (including intrinsic and allergic asthma) and urinary tract obstruction.
- **Drug Interactions**: the interaction query was completed. It returned only pharmacological target relationships, with no drug-drug interactions graded by level: acetylcholinesterase (ACHE) and butyrylcholinesterase (BCHE).
- **Population-specific cautions from the literature**: cholinesterase inhibitors may worsen some congenital myasthenic syndromes and may be poorly effective or harmful in MuSK-positive MG. Increased sensitivity to non-depolarizing neuromuscular blockers has been described in patients taking pyridostigmine.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is mechanistically sound, but it largely restates the existing indication (a subtype of myasthenia gravis). There are no clinical trials, and the supporting literature has no controlled evidence specific to this subtype. These gaps block progression to safety screening.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications (currently a blocking gap)
- Detailed mechanism of action data
- Evidence on pyridostigmine response in the thymic hyperplasia subtype, including separation of AChR-positive from MuSK-positive patients
- Dedicated evaluation of neonatal dosing and safety if neonatal MG is pursued
- Mapping of broad predictions (peripheral autoimmune disease, receptor activity disease) to specific diseases before further assessment

<!-- review:begin nz-lic-20261031-pyridostigmine-1 -->

> **Review correction (2026-10-31)**: Originally stated: "Detailed mechanism of action data / Clarification of the regulatory position, since the only New Zealand authorization is cancelled and its approved indication text is not recorded" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-10-31). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261031-pyridostigmine-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-10-31 | Removed: "Clarification of the regulatory position, since the only New Zealand authorization is cancelled and its approved indication text is not reco" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Pryidostigmine Bromide (pyridostigmine bromide) prescribing information, Rising Pharma Holdings, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=beda905e-005a-439d-ac74-92db4e269780) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: pyridostigmine bromide prescribing information, Amneal Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=52d6f195-165a-400b-a13b-489e94bcf0b0) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Mestinon added as a quotation | Added a sourced section | [Mestinon — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/Mestinontab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

