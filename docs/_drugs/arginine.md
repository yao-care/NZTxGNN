---
layout: default
title: Arginine
parent: Model Prediction Only (L5)
nav_order: 43
evidence_level: L5
indication_count: 1
monitor_inn: "ARGININE"
predicted_indications: ["gastroparesis (disease)"]
last_modified_at: 2026-12-01
description: "Arginine: predicted new indication gastroparesis (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Arginine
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

## Arginine: L-arginine amino acid, nitric oxide precursor → Gastroparesis (gastroparesis (disease))
{: .text-alpha }

## One-Sentence Summary

Arginine is an amino acid that serves as the substrate for nitric oxide production in the body.
The TxGNN model predicts it may be useful for **gastroparesis**,
but there are currently **no registered clinical trials** and only **preclinical literature (animal studies, a case report)** supporting this direction.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | gastroparesis |
| TxGNN Prediction Score | 0.9942 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for arginine: "Intravenous infusion of R-Gene ® 10 often induces a pronounced rise in the plasma level of human growth hormone (HGH) in subjects with intact pituitary function. This rise is usually diminished or absent in patients with impairment of this function." ([DailyMed: R-Gene (arginine hydrochloride) prescribing information, Pharmacia & Upjohn Company LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6accf33f-9841-4327-8923-93c42020ef12), label version 2024-04-02; accessed 2026-12-01.) Based on known biology, L-arginine is the substrate for neuronal nitric oxide synthase (nNOS), which produces nitric oxide (NO). NO is the main inhibitory neurotransmitter driving relaxation of the gastric fundus and pyloric sphincter.

Loss of nNOS and impaired nitrergic signalling in myenteric neurons are recognised features of diabetic and other forms of gastroparesis. A mouse study reported that glucocorticoids induce gastroparesis through depletion of L-arginine, which suggests that replenishing the substrate could be a plausible approach. A rat Parkinson's disease model also shows impaired nitrergic relaxation in the pyloric sphincter, consistent with the same pathway.

However, this evidence is indirect and preclinical. None of the cited studies tests arginine in people with gastroparesis, so the high score is a computational prediction and not clinical proof.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [25057793](https://pubmed.ncbi.nlm.nih.gov/25057793/) | 2014 | Animal study (mouse) | Endocrinology | Glucocorticoids induced gastroparesis in mice through depletion of L-arginine |
| [35380456](https://pubmed.ncbi.nlm.nih.gov/35380456/) | 2022 | Animal study (rat) | Am J Physiol Gastrointest Liver Physiol | Impaired nitrergic relaxation of the pyloric sphincter in a Parkinson's disease rat model with gastroparesis |
| [18312542](https://pubmed.ncbi.nlm.nih.gov/18312542/) | 2008 | Animal study (rat) | Neurogastroenterol Motil | Myenteric neuropathy and nNOS changes in the jejunum of diabetic BB-rats |
| [19023028](https://pubmed.ncbi.nlm.nih.gov/19023028/) | 2009 | Animal study (dog) | Am J Physiol Gastrointest Liver Physiol | Gastric electrical stimulation improved vagotomy-impaired gastric accommodation via the nitrergic pathway |
| [31984783](https://pubmed.ncbi.nlm.nih.gov/31984783/) | 2020 | Animal study (rat) | Am J Physiol Gastrointest Liver Physiol | Sacral nerve stimulation increased gastric accommodation |
| [21193530](https://pubmed.ncbi.nlm.nih.gov/21193530/) | 2011 | Animal study | Am J Physiol Gastrointest Liver Physiol | Hyperglycaemia inhibited gastric motility via nodose ganglia KATP channels |
| [18322959](https://pubmed.ncbi.nlm.nih.gov/18322959/) | 2008 | Animal study (mouse) | World J Gastroenterol | Gastric motor effects of ghrelin and GHRP-6 in diabetic mice with gastroparesis |
| [8194696](https://pubmed.ncbi.nlm.nih.gov/8194696/) | 1994 | Animal study (rat) | Gastroenterology | Delayed gastric emptying after food-protein anaphylaxis in rats |

All of these are animal or mechanistic studies; only the first two relate to the arginine or nitrergic pathway directly.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2609282 | Solgar | Arginine | Cap 500 mg | Yes |
| 2393786 | Biomed | Arginine | Powder | Yes |
| 2668750 | Arginine2000 | Arginine | Powder, 4 g sachets | Yes |
| 2400588 | Clinicians | Arginine | Tab 1,000 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

No approved indication text is recorded for any of them.

<!-- review:begin nz-lic-20261106-arginine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The licence records compiled for this report list four single-ingredient arginine products (Biomed powder, Solgar 500 mg capsule, Arginine2000 4 g sachet powder, Clinicians 1,000 mg tablet). No approved indication text is recorded for any of them." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-arginine-1 -->

## Safety Considerations

Safety data from the package insert is not available; please refer to the package insert for safety information. No drug interaction records were found in the data compiled for this report.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction score is high and the nitric oxide pathway gives a plausible mechanism, but no study cited directly tests arginine in gastroparesis, so evidence stays at L5 (model prediction with only indirect preclinical support). Package insert safety data is also missing.

**To proceed, the following is needed:**
- Detailed mechanism of action data
- Package insert warnings and contraindications from Medsafe
- Preclinical or early clinical studies of arginine directly in gastroparesis
- Confirmation of the current licence status of the local products
- Safety review for patients with kidney disease, cardiovascular disease, or diabetes (the common gastroparesis population)

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "The licence records compiled for this report list four single-ingredient arginine products (Biomed powder, Solgar 500 mg capsule, Arginine20" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-01 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: R-Gene (arginine hydrochloride) prescribing information, Pharmacia & Upjohn Company LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=6accf33f-9841-4327-8923-93c42020ef12) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

