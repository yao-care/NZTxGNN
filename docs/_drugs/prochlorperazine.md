---
layout: default
title: Prochlorperazine
parent: Model Prediction Only (L5)
nav_order: 386
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-20
description: "Prochlorperazine: predicted new indication Retinal dystrophy with or without extraocular anomalies (evidence level L5). Approved use: Schizophrenia"
monitor_inn: "PROCHLORPERAZINE"
predicted_indications: ["retinal dystrophy with or without extraocular anomalies", "hydranencephaly (disease)", "congenital disorder of glycosylation with defective fucosylation", "myopia X-linked", "Charcot-Marie-Tooth disease, demyelinating, type 1G", "polymicrogyria, perisylvian, with cerebellar hypoplasia and arthrogryposis", "syndromic myopia", "myopia 26, X-linked, female-limited", "atypical glycine encephalopathy", "manic bipolar affective disorder"]
---

# Prochlorperazine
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

## Prochlorperazine: From Schizophrenia to Retinal Dystrophy with or without Extraocular Anomalies (Top TxGNN Prediction)
{: .text-alpha }

## One-Sentence Summary

Prochlorperazine is a phenothiazine antipsychotic and antiemetic, originally used for schizophrenia.
The TxGNN model's top-ranked prediction is **retinal dystrophy with or without extraocular anomalies**, but **no clinical trials and no publications** support it. The only candidate among the top 10 with any literature is **manic bipolar affective disorder** (7 publications, mostly historical, no trials), which is a research question rather than an actionable repurposing lead.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Schizophrenia |
| Predicted New Indication | Retinal dystrophy with or without extraocular anomalies |
| TxGNN Prediction Score | 1.0000 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (3 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 3 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of prochlorperazine as: Dopamine D2 receptor antagonist ([ChEMBL CHEMBL728 (prochlorperazine): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL728), CC BY-SA 3.0; accessed 2026-11-20.) Based on known pharmacology, prochlorperazine is a phenothiazine dopamine D2 receptor antagonist, and its efficacy in schizophrenia is established.

For the top prediction, retinal dystrophy with or without extraocular anomalies, no plausible mechanistic link was identified. This is a group of genetic retinal degenerations, and a symptomatic D2 antagonist has no known disease-modifying role. The very high score (1.0000) comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence.

The other top-ranked predictions show the same pattern. They are mostly rare congenital or metabolic conditions (hydranencephaly, congenital disorder of glycosylation, polymicrogyria, atypical glycine encephalopathy, Charcot-Marie-Tooth type 1G) and several forms of myopia. For myopia, dopamine signalling is implicated in eye growth, but the literature generally suggests dopamine agonism is protective, so D2 antagonism is of doubtful benefit.

The one biologically plausible candidate is **manic bipolar affective disorder** (rank 10, score 0.9998). Dopamine antagonism is how antipsychotics control mania and agitation, which is consistent with the original schizophrenia indication. However, newer and better-evidenced antipsychotics are available, so the incremental value of prochlorperazine is uncertain.

## Clinical Trial Evidence

Currently no related clinical trials registered, for the top prediction or for any of the other nine predictions.

## Literature Evidence

No literature is available for the top prediction (retinal dystrophy). The table below covers the only candidate with publications, manic bipolar affective disorder.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [19461391](https://pubmed.ncbi.nlm.nih.gov/19461391/) | 2009 | Review | J Psychiatr Pract | Use and safety of antipsychotic drugs during pregnancy, in the context of schizophrenia and related disorders |
| [26819726](https://pubmed.ncbi.nlm.nih.gov/26819726/) | 2015 | Pharmacovigilance/Cohort | J Pharm Health Care Sci | Hyperglycaemic adverse events with antipsychotics in FDA spontaneous adverse event reports |
| [14242542](https://pubmed.ncbi.nlm.nih.gov/14242542/) | 1965 | Review | Obstet Gynecol | Approach to severe psychological disorders of the puerperium |
| [14233737](https://pubmed.ncbi.nlm.nih.gov/14233737/) | 1964 | Survey/Case series | Am J Psychiatry | Electroshock therapy combined with phenothiazines and reserpine |
| [14222730](https://pubmed.ncbi.nlm.nih.gov/14222730/) | 1964 | Case series | L'Encephale | Psychodysleptic manifestations during treatment with psycholeptics |
| [14062306](https://pubmed.ncbi.nlm.nih.gov/14062306/) | 1963 | Review | La Tunisie Medicale | Agitation: emergency treatment approach for the general practitioner |
| [13617778](https://pubmed.ncbi.nlm.nih.gov/13617778/) | 1959 | Case report | Ann Med Psychol | Confusional dream-like attack caused by prochlorperazine in a mild manic-depressive patient |

None of these is a controlled efficacy study. Two are safety-focused, and the rest are historical clinical notes.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 255335 | Stemetil | Prochlorperazine | Inj 12.5 mg per ml, 1 ml | Yes |
| 2700131 | Prochlorperazine maleate (Brown & Burk) | Prochlorperazine | Tab 3 mg buccal | No |
| 2528886 | Nausafix | Prochlorperazine | Tab 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-prochlorperazine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Nausafix, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Nausafix is used in vertigo due to Meniere’s syndrome, labyrinthitis and other causes, and for nausea and vomiting from whatever cause. It may also be used for migraine, schizophrenia (particularly in the chronic stage), acute mania and as an adjunct to the short term management of anxiety.

Source: [Nausafix — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/Nausafixtab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2528886; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-prochlorperazine-1 -->

## Safety Considerations

- **Contraindications flagged in the knowledge graph** (drug-disease associations, not package insert text): cardiovascular conditions (hypertension, orthostatic hypotension, long QT syndrome, torsades de pointes, coronary artery disease, myocardial infarction); neurological conditions (epilepsy, basal ganglia disease, multiple system atrophy, blepharospasm, focal hand dystonia); blood disorders (neutropenia, agranulocytosis, thrombocytopenia); liver, kidney and gallbladder disease; hyperglycaemia; benign prostatic hyperplasia; gastric ulcer; obesity; substance abuse/dependence; and female breast carcinoma.
- **Drug interactions**: 100 interactions were found. Examples include two **Major** interactions, with **bupropion** and **potassium citrate**. Many **Moderate** interactions were also found, including antidiabetics (metformin, pioglitazone, alogliptin, canagliflozin, chlorpropamide, acarbose, albiglutide), anticholinergics (atropine, hyoscyamine, glycopyrronium), morphine, epinephrine, clarithromycin, loperamide and lorcaserin.
- Safety signals in the literature include hyperglycaemic adverse events with antipsychotics.

Package insert warnings and contraindications were not available, so please refer to the package insert for authoritative safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The top prediction (retinal dystrophy with or without extraocular anomalies) is supported only by a TxGNN model (deep learning) score, with no trials, no literature and no plausible mechanism, so it may reflect similarities the model learned between related diseases, not biological evidence. Manic bipolar affective disorder is biologically plausible but has only historical, low-quality evidence, and better-established alternatives exist, so it should be treated as a research question rather than a repurposing candidate.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe (a blocking gap for safety screening)
- Detailed mechanism of action data
- For manic bipolar disorder: a systematic literature review and comparison against current antipsychotic standards of care
- For any candidate: preclinical or mechanistic evidence supporting a link before further investment

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-20 | "Currently, detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL728 (prochlorperazine): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL728) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Nausafix added as a quotation | Added a sourced section | [Nausafix — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/n/Nausafixtab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

