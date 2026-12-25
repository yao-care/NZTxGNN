---
layout: default
title: Folic Acid
parent: Model Prediction Only (L5)
nav_order: 213
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-24
monitor_inn: "FOLIC ACID"
predicted_indications: ["biotin metabolic disease"]
description: "Folic Acid: predicted new indication Biotin metabolic disease (evidence level L5). In New Zealand: 4 Pharmac Schedule items"
---

# Folic Acid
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

## Folic Acid: Biotin metabolic disease
{: .text-alpha }

## One-Sentence Summary

Folic acid (vitamin B9) was originally used to treat vitamin deficiency disorders and anaemias, particularly folic acid deficiency anaemia.
The TxGNN model predicts it may be effective for **biotin metabolic disease**, but there are **no registered clinical trials** and only general, indirect literature (**20 publications**, mostly narrative reviews on vitamins) supporting this direction.
This is a model-only prediction without direct clinical support.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Biotin metabolic disease |
| TxGNN Prediction Score | 0.9949 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (4 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 4 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for folic acid: "Folic acid acts on megaloblastic bone marrow to produce a normoblastic marrow. In man, an exogenous source of folate is required for nucleoprotein synthesis and the maintenance of normal erythropoiesis. Folic acid is the precursor of tetrahydrofolic acid, which is involved as a cofactor for transformylation reactions in the biosynthesis of purines and thymidylates of nucleic acids." ([DailyMed: folic acid prescribing information, Ayurax, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=96618bf8-6c03-4df3-9896-b7ef27ca392a), label version 2026-10-05; accessed 2026-11-19.) Based on known information, folic acid is a water-soluble B vitamin, its efficacy in folate-deficiency anaemia is well established, and it may be loosely connected to biotin metabolism at the pathway level.

Folate supports one-carbon transfer for nucleotide and amino acid synthesis. Biotin is the cofactor for carboxylases (for example propionyl-CoA carboxylase and pyruvate carboxylase) involved in gluconeogenesis, fatty acid synthesis and amino acid catabolism. Both are cofactor-type vitamins, so they sit close together in a metabolic network.

However, this link is weak. Biotin metabolic diseases (such as biotinidase deficiency and holocarboxylase synthetase deficiency) arise from defects in biotin recycling or attachment, and folate supplementation does not correct these. The very high TxGNN score most likely reflects shared vitamin and cofactor network proximity rather than a validated therapeutic mechanism. The standard of care for primary biotin metabolic disorders is biotin supplementation.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

The compiled literature is almost entirely narrative reviews or indirect studies on vitamins in general. None tests folic acid as a treatment for biotin metabolic disease. A selection of the most relevant publications:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [23622402](https://pubmed.ncbi.nlm.nih.gov/23622402/) | 2013 | Review | Handbook of Clinical Neurology | Overview of vitamin-responsive disorders (cobalamin, folate, biotin, B1, E); describes inborn errors of vitamin metabolism and their vitamin-specific treatment |
| [38203763](https://pubmed.ncbi.nlm.nih.gov/38203763/) | 2024 | Review | International Journal of Molecular Sciences | Vitamin B12 deficiency and the nervous system; B12, biotin and folate share linked metabolic reactions |
| [7027768](https://pubmed.ncbi.nlm.nih.gov/7027768/) | 1981 | Review | Acta Vitaminologica et Enzymologica | Vitamins in metabolic diseases: malabsorption, errors of vitamin metabolism and vitamin-dependent syndromes |
| [41692080](https://pubmed.ncbi.nlm.nih.gov/41692080/) | 2026 | Review | Clinics in Dermatology | B vitamins in cellular metabolism and erythrocyte synthesis |
| [14989256](https://pubmed.ncbi.nlm.nih.gov/14989256/) | 2004 | Review | Archives of Biochemistry and Biophysics | Micronutrient deficiencies (including folic acid) and DNA damage; case for optimised supplement intake |
| [37123774](https://pubmed.ncbi.nlm.nih.gov/37123774/) | 2023 | Review | Cureus | Vitamins and type 2 diabetes; thiamine, pyridoxine and biotin lower in diabetes |
| [25388747](https://pubmed.ncbi.nlm.nih.gov/25388747/) | 2015 | Review | Endocrine, Metabolic & Immune Disorders Drug Targets | Individual and combined vitamins in type 2 diabetes |
| [38350491](https://pubmed.ncbi.nlm.nih.gov/38350491/) | 2025 | Cohort | Nutrition Reviews | Micronutrient status in children with severe wasting; implications for rehabilitation formulations |
| [13199008](https://pubmed.ncbi.nlm.nih.gov/13199008/) | 1954 | Animal study | Biologica Latina | Biotin deficiency and combined biotin and folic acid deficiency induced in rats |
| [16183151](https://pubmed.ncbi.nlm.nih.gov/16183151/) | 2006 | Animal study | International Journal of Cardiology | Folic acid reduced VCAM-1 expression in aortas of hyperhomocysteinaemic rats |

---

## New Zealand Market Information

The records contain no approved indication text.

<!-- review:begin nz-lic-20261106-folic_acid-1 -->

> **Review correction (2026-11-06)**: Originally stated: "All 3 licences are valid. The records contain no approved indication text." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-folic_acid-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 344850 | Biomed | Folic acid | Oral liq 50 mcg per ml | Yes |
| 2610566 | Folic Acid multichem | Folic acid | Tab 0.8 mg | Yes |
| 2633450 | Folic Acid Viatris | Folic acid | Tab 5 mg | Yes |
| 2615584 | Ferro-F-Tabs | Ferrous fumarate with folic acid | Tab 310 mg (100 mg elemental) with folic acid 350… | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-folic_acid-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for folic acid. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Folic acid is absorbed from the small intestine, primarily from the proximal portion. Folic acid appears in the plasma approximately 15 to 30 minutes after an oral dose; peak levels are generally reached within 1 hour." |
| Distribution | "Folic acid as well as its physiologically active metabolite, L-5-methyl tetrahydro folate (L-5-MTHF), can be bound to plasma proteins when entering the systemic circulation. The fraction of folic acid bound to plasma proteins, particularly albumin, ranges between ~50% to 64%." |
| Metabolism | "The first step in the metabolism of folic acid is its reduction to dihydrofolate via dihydrofolate reductase. Subsequently, dihydrofolate is further reduced to tetrahydrofolate (THF)." |
| Elimination | "After intravenous administration, folic acid is rapidly cleared from the plasma. Following oral administration, majority of the dose was recovered in the urine." |

Source: [DailyMed: folic acid prescribing information, Ayurax, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=96618bf8-6c03-4df3-9896-b7ef27ca392a), label version 2026-10-05; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-folic_acid-1 -->

<!-- review:begin nz-lsmpc-20261225-folic_acid-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Folic Acid Viatris, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> FOLIC ACID VIATRIS 5 mg tablets are indicated for the treatment of megaloblastic anaemia when folate deficiency is identified as the exclusive cause. Folate deficiency is a consequence of inadequate dietary intake, malabsorption, or increased utilisation in conditions such as pregnancy, lactation, haemolytic anaemia, hyperthyroidism, exfoliative dermatitis, and chronic infection.

Source: [Folic Acid Viatris — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/FolicAcidMylantab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2633450; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-folic_acid-1 -->

## Safety Considerations

- **Drug Interactions**: 100 interactions were found in total. Of those listed, pancrelipase is rated Moderate and sulfasalazine Minor. Others are of unknown severity, including calcitriol, pantoprazole, omeprazole, lansoprazole, glimepiride, metformin, acarbose, rosiglitazone, mesalazine, sucralfate, morphine, prednisone, triamcinolone, simvastatin, vancomycin, lactulose, nizatidine and palonosetron.
- **Disease-level contraindication signals (knowledge-graph derived, not label text)**: The knowledge graph links folic acid with a broad set of conditions, for example kidney disease, nephrolithiasis, diabetes mellitus and diabetic ketoacidosis, hyperparathyroidism, hypercalcaemia, sarcoidosis, bipolar disorder, peptic ulcer disease, inflammatory bowel disease and ulcerative colitis, haemolytic anaemia, sickle cell anaemia, hereditary haemochromatosis, Wilson disease and primary hyperoxaluria. These come from graph relationships rather than product labelling, and several look implausible for folic acid, so they need verification against the package insert before any interpretation.

Package insert warnings and contraindications were not available, so please refer to the package insert for authoritative safety information.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a high model score (Evidence Level L5). There are no clinical trials, the literature is indirect, and the mechanism does not support folate correcting biotin pathway defects.

**To proceed, the following is needed:**
- Mechanism of action data for folic acid, and a clear mechanistic argument for benefit in biotinidase or holocarboxylase synthetase deficiency
- Package insert warnings and contraindications from Medsafe, to complete safety screening
- Direct preclinical or clinical evidence of folic acid in biotin metabolic disorders, which is currently absent
- A clinical rationale for use beyond standard biotin therapy, such as an adjunctive role
- Clarification of the regulatory position

<!-- review:begin nz-lic-20261106-folic_acid-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of the regulatory position, since all 3 New Zealand licences are valid" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-folic_acid-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All 3 licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "since all 3 New Zealand licences are valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: folic acid prescribing information, Ayurax, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=96618bf8-6c03-4df3-9896-b7ef27ca392a) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Metabolism, Elimination), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: folic acid prescribing information, Ayurax, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=96618bf8-6c03-4df3-9896-b7ef27ca392a) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Folic Acid Viatris added as a quotation | Added a sourced section | [Folic Acid Viatris — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/f/FolicAcidMylantab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

